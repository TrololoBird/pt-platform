"""True and early PP candidates from alternating, confirmed swings."""

from collections.abc import Iterator
from dataclasses import dataclass

import numpy as np

from pt_platform.indicators.common import OHLCVArrays, causal_pivot_confirmations


@dataclass(frozen=True, slots=True)
class SwingBreak:
    pivot: int
    bull: bool
    early: bool
    bottom: float
    top: float


def confirmed_breaks(data: OHLCVArrays) -> Iterator[tuple[int, SwingBreak]]:
    """Keep the last true swing armed while an earlier reversal is possible."""
    ph, pl = causal_pivot_confirmations(data.high, data.low)
    upper = np.maximum(data.open, data.close).tolist()
    lower = np.minimum(data.open, data.close).tolist()
    highs, lows = data.high.tolist(), data.low.tolist()
    last_high = last_low = -1
    armed: dict[tuple[bool, bool], SwingBreak] = {}
    for t, (h, low) in enumerate(zip(ph.tolist(), pl.tolist(), strict=True)):
        # An outside candle cannot establish an order between its own extremes.
        if h >= 0 and low < 0:
            if 0 <= last_high < last_low < h:
                early = highs[h] <= highs[last_high]
                if not early:
                    armed.pop((False, True), None)
                if lower[last_low] > lows[last_low]:
                    armed[False, early] = SwingBreak(
                        last_low, False, early, lows[last_low], lower[last_low]
                    )
            last_high = h
        elif low >= 0 and h < 0:
            if 0 <= last_low < last_high < low:
                early = lows[low] >= lows[last_low]
                if not early:
                    armed.pop((True, True), None)
                if highs[last_high] > upper[last_high]:
                    armed[True, early] = SwingBreak(
                        last_high, True, early, upper[last_high], highs[last_high]
                    )
            last_low = low
        if not armed or lower[t] == upper[t] or lower[t - 1] == upper[t - 1]:
            continue
        for key, candidate in tuple(armed.items()):
            beyond = (
                min(lower[t], lower[t - 1]) > candidate.top
                if candidate.bull
                else max(upper[t], upper[t - 1]) < candidate.bottom
            )
            if beyond:
                del armed[key]
                yield t, candidate
