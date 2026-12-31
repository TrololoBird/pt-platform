"""True and early PP candidates from alternating, confirmed swings."""

from collections.abc import Iterator
from dataclasses import dataclass, replace

import numpy as np

from pt_platform.indicators.common import OHLCVArrays, causal_pivot_confirmations


@dataclass(frozen=True, slots=True)
class SwingBreak:
    pivot: int
    bull: bool
    early: bool
    bottom: float
    top: float
    extreme: float
    previous_idx: int
    leg_idx: int
    armed_idx: int
    first_body_idx: int | None = None


@dataclass(frozen=True, slots=True)
class BreakOrigin:
    """Open times of native closed bars. No inferred intra-candle ordering."""

    tf: str
    previous_extreme_ms: int
    protected_pivot_ms: int
    leg_extreme_ms: int
    armed_ms: int
    first_body_ms: int
    final_body_ms: int
    base_id: str | None


def confirmed_breaks(data: OHLCVArrays) -> Iterator[tuple[int, SwingBreak]]:
    """Arm only the wick that launched a confirmed trend extreme.

    For a bearish reversal the sequence is L H HL HH. An optional subsequent
    HL and failed high protect an additional, early level. Mirror for bulls.
    Each new trend extreme replaces the protected leg. A break consumes it.
    """
    ph, pl = causal_pivot_confirmations(data.high, data.low)
    upper = np.maximum(data.open, data.close).tolist()
    lower = np.minimum(data.open, data.close).tolist()
    highs, lows = data.high.tolist(), data.low.tolist()
    pivots: list[int] = []
    last_high = False
    protected: dict[bool, SwingBreak] = {}
    failed: dict[bool, tuple[SwingBreak, float]] = {}
    for t, (h, low) in enumerate(zip(ph.tolist(), pl.tolist(), strict=True)):
        # An outside bar cannot establish an order between its own extremes.
        if (h >= 0) != (low >= 0):
            high = h >= 0
            p = h if high else low
            extrema = highs if high else lows
            origins = lows if high else highs
            sign = 1 if high else -1
            if pivots and high == last_high:
                if sign * (extrema[p] - extrema[pivots[-1]]) > 0:
                    pivots[-1] = p
            else:
                pivots = [*pivots[-5:], p]
                last_high = high
            if len(pivots) >= 4 and pivots[-1] == p:
                a, b, origin, extreme = pivots[-4:]
                bull = not high
                trend_leg = sign * (origins[origin] - origins[a]) > 0
                advance = sign * (extrema[extreme] - extrema[b])
                # Equality gives no proof of a failed leg. A replacement pivot must
                # qualify again before its previous failed candidate can be used.
                failed.pop(bull, None)
                bottom, top = (
                    (upper[origin], highs[origin]) if bull else (lows[origin], lower[origin])
                )
                if trend_leg and advance > 0:
                    failed.clear()
                    protected.clear()
                    if top >= bottom:
                        protected[bull] = SwingBreak(
                            origin, bull, False, bottom, top, extrema[extreme], b, extreme, t
                        )
                elif (
                    trend_leg
                    and advance < 0
                    and len(pivots) == 6
                    and sign * (origins[a] - origins[pivots[0]]) > 0
                    and sign * (extrema[b] - extrema[pivots[1]]) > 0
                    and top >= bottom
                ):
                    failed[bull] = (
                        SwingBreak(
                            origin, bull, True, bottom, top, extrema[b], b, extreme, t
                        ),
                        extrema[b],
                    )

        for bull in (False, True):
            if bull in failed:
                _, limit = failed[bull]
                if lows[t] < limit if bull else highs[t] > limit:
                    del failed[bull]
        if t == 0 or lower[t] == upper[t]:
            continue
        prev_idx = (
            t - 1
            if lower[t - 1] != upper[t - 1]
            else (t - 2 if t >= 2 and lower[t - 2] != upper[t - 2] else -1)
        )
        if prev_idx < 0:
            continue
        # Platform policy for the course body rule: either 2 consecutive full bodies (t-1, t) or
        # 2 full bodies spanning 3 bars (t-2, t) when bar t-1 pauses without closing inside.
        edges = {True: min(lower[t], lower[prev_idx]), False: max(upper[t], upper[prev_idx])}
        for bull, armed in tuple(protected.items()):
            edge = edges[bull]
            pause_ok = prev_idx == t - 1 or (
                lower[t - 1] > armed.top if bull else upper[t - 1] < armed.bottom
            )
            if pause_ok and (edge > armed.top if bull else edge < armed.bottom):
                del protected[bull]
                failed.clear()
                pivots = pivots[-2:]
                yield t, replace(armed, first_body_idx=prev_idx)
                break
        else:
            for bull in (False, True):
                if bull in failed:
                    candidate, _ = failed[bull]
                    edge = edges[bull]
                    pause_ok = prev_idx == t - 1 or (
                        lower[t - 1] > candidate.top if bull else upper[t - 1] < candidate.bottom
                    )
                    if pause_ok and (edge > candidate.top if bull else edge < candidate.bottom):
                        del failed[bull]
                        yield t, replace(candidate, first_body_idx=prev_idx)
