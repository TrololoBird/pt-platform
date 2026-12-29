"""Closed observations on the native bar index or a consistent timestamp axis."""

import math
from dataclasses import dataclass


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
