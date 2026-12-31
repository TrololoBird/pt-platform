"""Closed observations on the native bar index or a consistent timestamp axis."""

import math
from dataclasses import dataclass
from typing import NamedTuple


@dataclass(frozen=True, slots=True)
class Visit:
    ts: int
    price: float
    upper: bool


@dataclass(frozen=True, slots=True)
class RangeEvidence:
    first: Visit
    second: Visit
    third: Visit
    potential_ts: int
    formed_ts: int | None
    exit_ts: int | None


def range_evidence(
    visits: tuple[Visit, ...], *, cutoff: int, closed_exit: int | None = None,
    pullbacks: tuple[tuple[int, float], ...] = (),
) -> RangeEvidence | None:
    """Visits are alternating, native-TF facts. A fourth can also prove the pullback."""
    if len(visits) < 3:
        return None
    first, second, third = visits[:3]
    if not first.ts < second.ts < third.ts <= cutoff:
        return None
    if first.upper == second.upper or second.upper == third.upper:
        return None
    if not all(math.isfinite(v.price) for v in (first, second, third)):
        return None
    sign = 1 if first.upper else -1
    impulse = sign * (third.price - second.price)
    if impulse <= 0 or sign * (first.price - second.price) <= 0:
        return None
    fourth = visits[3] if len(visits) > 3 and visits[3].ts <= cutoff else None
    if fourth:
        if fourth.ts <= third.ts or fourth.upper == third.upper or not math.isfinite(fourth.price):
            return None
        pullbacks = (*pullbacks, (fourth.ts, fourth.price))
    potential = min((
        ts for ts, price in pullbacks
        if third.ts < ts <= cutoff and math.isfinite(price)
        and 2 * sign * (third.price - price) >= impulse
    ), default=None)
    if potential is None:
        return None
    formed = fourth.ts if fourth and fourth.ts >= potential else None
    exit_ts = closed_exit if formed is not None and closed_exit is not None and (
        formed < closed_exit <= cutoff
    ) else None
    return RangeEvidence(first, second, third, potential, formed, exit_ts)


@dataclass(frozen=True, slots=True)
class LevelEvidence:
    version: str
    cutoff: int
    bottom: float
    top: float
    passes: tuple[int, ...]
    traded_between: bool | None
    contiguous_from: int | None = None

    def double_trap(self) -> bool | None:
        """The flag describes the first certified alternating pair, never later passes."""
        pair = tuple(ts for ts in self.passes if ts <= self.cutoff)
        if len(pair) != 2 or pair[0] >= pair[1] or self.traded_between is None:
            return None
        return not self.traded_between

    def contact(self, low: float, high: float, val: float, poc: float, vah: float) -> str:
        if not all(map(math.isfinite, (low, high, self.bottom, self.top, val, poc, vah))):
            return "UNKNOWN"
        if not self.bottom <= val <= poc <= vah <= self.top or low > high:
            return "UNKNOWN"
        if low <= poc <= high:
            return "POC"
        if low <= vah and high >= val:
            return "VALUE_AREA"
        if low <= self.top and high >= self.bottom:
            return "BOX"
        return "OUTSIDE"


class LevelHistory(NamedTuple):
    """First facts in native bar-open milliseconds. No order or fill state."""

    role: str
    native_step_ms: int | None = None
    path_end_ms: int | None = None
    squeeze_ms: int | None = None
    consumed_ms: int | None = None
    box_ms: int | None = None
    va_ms: int | None = None
    poc_ms: int | None = None
    reaction_ms: int | None = None
    outer_breach_ms: int | None = None
    in_path_ms: int | None = None
    pass_ms: int | None = None
    return_ms: int | None = None
    hold_ms: int | None = None
    retest_ms: int | None = None
    ambiguous_ms: int | None = None
    inner_close_ms: int | None = None
    entered_ms: int | None = None
    rotation_ms: int | None = None
    both_sides_ms: int | None = None
    child_id: str | None = None
    child_side: str | None = None
    child_exit_ms: int | None = None
    child_direction: str | None = None
    resolved_role: str | None = None
    pair: str = "UNKNOWN"

    @property
    def fresh(self) -> bool:
        return (
            self.va_ms is None and self.reaction_ms is None and self.rotation_ms is None
            and self.pass_ms is None and self.consumed_ms is None and self.squeeze_ms is None
        )

    def snapshot(self) -> dict[str, str | int | None]:
        return {
            **self._asdict(),
            "original_freshness": (
                "SPENT" if not self.fresh
                else "UNKNOWN" if self.ambiguous_ms is not None else "UNSPENT"
            ),
            "observed_double_trap": (
                "YES" if self.pair == "TWO_PASSES" else "NO" if self.pair == "TRADED" else "UNKNOWN"
            ),
            "order_status": "UNKNOWN",
            "position_outcome": "UNKNOWN",
        }

    def observe_bar(
        self,
        zone_id: str,
        ts: int,
        bottom: float,
        top: float,
        contiguous_from: int | None,
        val: float,
        poc: float,
        vah: float,
        o: float,
        high: float,
        low: float,
        c: float,
        prev: float,
        *,
        reaction: bool,
        outer_low: float,
        outer_high: float,
        consumed: bool = False,
        squeeze: bool = False,
    ) -> LevelHistory:
        """Fast inline equivalent of LevelEvidence + contact + observe without allocation."""
        if not (
            math.isfinite(low)
            and math.isfinite(high)
            and math.isfinite(bottom)
            and math.isfinite(top)
            and math.isfinite(val)
            and math.isfinite(poc)
            and math.isfinite(vah)
            and bottom <= val <= poc <= vah <= top
            and low <= high
            and math.isfinite(o)
            and math.isfinite(c)
            and math.isfinite(prev)
        ):
            return self._replace(
                ambiguous_ms=ts if self.ambiguous_ms is None else self.ambiguous_ms,
            )
        if low <= poc <= high:
            contact = "POC"
            edge = True
            area = True
        elif low <= vah and high >= val:
            contact = "VALUE_AREA"
            edge = True
            area = True
        elif low <= top and high >= bottom:
            contact = "BOX"
            edge = True
            area = False
        else:
            contact = "OUTSIDE"
            edge = False
            area = False
        return self._observe_core(
            zone_id, ts, bottom, top, contiguous_from, contact, edge, area,
            o, high, low, c, prev,
            reaction=reaction, outer_low=outer_low, outer_high=outer_high,
            consumed=consumed, squeeze=squeeze,
        )

    def observe(
        self, level: LevelEvidence, contact: str, o: float, high: float, low: float, c: float,
        prev: float, *, reaction: bool, outer_low: float, outer_high: float,
        consumed: bool = False, squeeze: bool = False,
    ) -> LevelHistory:
        """Use the last known outside side and closed price. No assumed wick sequence."""
        if contact == "UNKNOWN" or not all(map(math.isfinite, (o, c, prev))):
            return self._replace(
                ambiguous_ms=level.cutoff if self.ambiguous_ms is None else self.ambiguous_ms,
            )
        return self._observe_core(
            level.version, level.cutoff, level.bottom, level.top, level.contiguous_from,
            contact, contact != "OUTSIDE", contact in ("POC", "VALUE_AREA"),
            o, high, low, c, prev,
            reaction=reaction, outer_low=outer_low, outer_high=outer_high,
            consumed=consumed, squeeze=squeeze,
        )

    def _observe_core(
        self,
        zone_id: str,
        ts: int,
        bottom: float,
        top: float,
        contiguous_from: int | None,
        contact: str,
        edge: bool,
        area: bool,
        o: float,
        high: float,
        low: float,
        c: float,
        prev: float,
        *,
        reaction: bool,
        outer_low: float,
        outer_high: float,
        consumed: bool = False,
        squeeze: bool = False,
    ) -> LevelHistory:
        bull = self.role == "BULL"
        crossed = c < bottom if bull else c > top
        back = c > top if bull else c < bottom
        full = low <= bottom and high >= top
        beyond = low < outer_low if bull else high > outer_high
        prior_out = prev > top if bull else prev < bottom
        from_far = prev < bottom if bull else prev > top
        first = self.pass_ms
        returned = self.return_ms
        ambiguous = self.ambiguous_ms
        if (first is not None or self.entered_ms is not None) and returned is None and (
            self.native_step_ms is None or self.path_end_ms is None
            or (
                self.path_end_ms < contiguous_from if contiguous_from is not None
                else ts - self.path_end_ms != self.native_step_ms
            )
        ):
            ambiguous = ts if ambiguous is None else ambiguous
        opened_near = o >= top if bull else o <= bottom
        opened_beyond = o <= bottom if bull else o >= top
        inside = bottom < c < top
        entered = self.entered_ms
        if first is None and inside and prior_out and opened_near:
            entered = ts
        if first is None and crossed and (
            (entered is not None and bottom <= o <= top) or (full and prior_out and opened_near)
        ):
            first = ts
        elif (
            first is not None and returned is None and back and full and from_far and opened_beyond
        ):
            returned = ts
        elif (full and (prior_out or from_far)) or (crossed and prior_out and not edge):
            ambiguous = ts if ambiguous is None else ambiguous
        held = max(o, c) < bottom if bull else min(o, c) > top
        later = first is not None and ts > first and self.return_ms is None
        retest = later and from_far and edge and crossed and not full
        in_path = later and edge and returned is None
        if back or first is not None:
            entered = None
        role = self.resolved_role
        if retest and reaction and area:
            role = "BEAR" if bull else "BULL"
        inside_between = (
            ts if inside and self.inner_close_ms is None else self.inner_close_ms
        )
        new_squeeze = ts if squeeze and self.squeeze_ms is None else self.squeeze_ms
        new_consumed = ts if consumed and self.consumed_ms is None else self.consumed_ms
        new_box = ts if edge and self.box_ms is None else self.box_ms
        new_va = ts if area and self.va_ms is None else self.va_ms
        new_poc = ts if contact == "POC" and self.poc_ms is None else self.poc_ms
        new_react = ts if reaction and self.reaction_ms is None else self.reaction_ms
        new_outer = ts if beyond and self.outer_breach_ms is None else self.outer_breach_ms
        new_in_path = ts if in_path and self.in_path_ms is None else self.in_path_ms
        new_hold = ts if later and held and not edge and self.hold_ms is None else self.hold_ms
        new_retest = ts if retest and self.retest_ms is None else self.retest_ms
        changed = (
            role != self.resolved_role
            or new_squeeze != self.squeeze_ms
            or new_consumed != self.consumed_ms
            or new_box != self.box_ms
            or new_va != self.va_ms
            or new_poc != self.poc_ms
            or new_react != self.reaction_ms
            or first != self.pass_ms
            or returned != self.return_ms
            or ambiguous != self.ambiguous_ms
            or entered != self.entered_ms
            or new_outer != self.outer_breach_ms
            or new_in_path != self.in_path_ms
            or new_hold != self.hold_ms
            or new_retest != self.retest_ms
            or inside_between != self.inner_close_ms
        )
        if not changed:
            if (
                contiguous_from is not None
                or ((first is None and entered is None) or self.return_ms is not None)
                or self.path_end_ms == ts
            ):
                return self
            facts = self._replace(path_end_ms=ts)
            if first is None or returned is None or self.return_ms is not None:
                return facts
        else:
            facts = self._replace(
                resolved_role=role,
                squeeze_ms=new_squeeze,
                consumed_ms=new_consumed,
                box_ms=new_box,
                va_ms=new_va,
                poc_ms=new_poc,
                reaction_ms=new_react,
                pass_ms=first,
                return_ms=returned,
                ambiguous_ms=ambiguous,
                entered_ms=entered,
                outer_breach_ms=new_outer,
                in_path_ms=new_in_path,
                hold_ms=new_hold,
                retest_ms=new_retest,
                inner_close_ms=inside_between,
            )
            if (first is not None or entered is not None) and self.return_ms is None:
                facts = facts._replace(path_end_ms=ts)
        if first is None or returned is None or self.return_ms is not None:
            return facts
        overlap = self.rotation_ms is not None
        unknown = (
            ambiguous is not None or self.inner_close_ms is not None
            or self.in_path_ms is not None
            or (self.reaction_ms is not None and first <= self.reaction_ms < returned)
        )
        pair = LevelEvidence(
            zone_id, ts, bottom, top, (first, returned),
            True if overlap else None if unknown else False,
            contiguous_from,
        ).double_trap()
        if pair is True:
            return facts._replace(pair="TWO_PASSES", resolved_role=self.role)
        return facts._replace(pair="TRADED" if pair is False else "UNKNOWN")

    def formation(
        self, bottom: float, top: float, child_id: str, start: int, confirmed: int,
        lower: float, upper: float, val: float, vah: float, direction: str,
        min_close: float, max_close: float,
    ) -> LevelHistory:
        """Relate one independently confirmed native profile to the older box."""
        if self.box_ms is None or start > confirmed or not lower <= val <= vah <= upper:
            return self
        above = lower > top
        below = upper < bottom
        own = above if self.role == "BULL" else below
        far = below if self.role == "BULL" else above
        if self.box_ms > confirmed or min_close > max_close:
            return self
        if own and direction == self.role and self.pass_ms is None:
            side = "ORIGINAL_SIDE"
        elif far and self.pass_ms is not None and self.pass_ms < start and self.return_ms is None:
            side = "OTHER_SIDE"
        elif val <= top and vah >= bottom and lower < bottom and upper > top:
            side = "ACROSS"
        else:
            return self
        if self.child_id is not None and (self.rotation_ms is not None or side != "ACROSS"):
            return self
        return self._replace(
            child_id=child_id, child_side=side, child_exit_ms=confirmed,
            child_direction=direction, rotation_ms=confirmed if side == "ACROSS" else None,
            both_sides_ms=(
                confirmed if side == "ACROSS" and min_close < bottom and max_close > top else None
            ),
        )
