"""Same-symbol structural context as of a closed Futures candle."""

from dataclasses import dataclass

import numpy as np

from pt_platform.core.types import TF_MS, Timeframe
from pt_platform.indicators.common import OHLCVArrays, atr_wilder, ema
from pt_platform.indicators.liquidity_detector import LiquidityZone, compute_liquidity_detector
from pt_platform.indicators.profile_context import closed_weeks, successive_lows
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import load_market_snapshot


@dataclass(frozen=True, slots=True)
class Frame:
    tf: str
    close_ms: int
    trend: int
    zones: tuple[LiquidityZone, ...] = ()
    new_lows: bool = False


@dataclass(frozen=True, slots=True)
class Context:
    frames: tuple[Frame, ...] = ()
    missing: tuple[str, ...] = ()

    def summary(self) -> dict[str, object]:
        return {
            "missing": list(self.missing),
            "frames": [
                dict(
                    tf=f.tf,
                    close_ms=f.close_ms,
                    trend=f.trend,
                    new_lows=f.new_lows,
                    levels=len(f.zones),
                )
                for f in self.frames
            ],
        }


def frame(symbol: str, tf: str, bars: OHLCVArrays) -> Frame:
    """Impulse = directional displacement >= 1.5 prior ATR in three bars above/below EMA20."""
    assert bars.close_ts is not None
    close = bars.close
    trend = 0
    if len(close) >= 20:
        atr = atr_wilder(bars.high, bars.low, close)
        avg = ema(close, 20)
        sign = int(np.sign(close[-1] - close[-4]))
        if (
            sign * (close[-1] - close[-4]) >= 1.5 * atr[-4]
            and sign * (close[-1] - avg[-1]) > 0
            and sign * (avg[-1] - avg[-4]) > 0
        ):
            trend = sign
    result = compute_liquidity_detector(bars, symbol=symbol, tf=tf)
    zones = tuple(
        z
        for z in result.zones
        if z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP") and z.kind != "WICK_REJECTION"
    )
    return Frame(tf, int(bars.close_ts[-1]), trend, zones, tf == "1d" and successive_lows(bars.low))


class HigherTimeframes:
    """Cache only the last closed snapshot per instrument and TF, never an unfinished candle."""

    def __init__(self, db: DBWriter | ReadOnlyPool) -> None:
        self.db = db
        self.cache: dict[tuple[str, str], Frame] = {}

    def load(self, symbol: str, tf: Timeframe, close_ms: int) -> Context:
        frames: list[Frame] = []
        missing: list[str] = []
        native: tuple[Timeframe, ...] = ("1d", "4h", "1h")
        for higher in native:
            if TF_MS[higher] <= TF_MS[tf] and higher != "1d":
                continue
            step = TF_MS[higher]
            end = (close_ms + 1) // step * step - 1
            key = (symbol, higher)
            f = self.cache.get(key)
            if f is None or f.close_ms != end:
                snap = load_market_snapshot(
                    self.db,
                    symbol,
                    higher,
                    include_oi=False,
                    include_force_orders=False,
                    as_of_open_ts=end + 1 - step,
                )
                if (
                    snap is None
                    or snap.n_bars < 20
                    or int(snap.close_ts[-1]) != end
                    or np.any(np.diff(snap.open_ts[-20:]) != step)
                ):
                    missing.append(higher)
                    continue
                bars = OHLCVArrays.from_snapshot(snap, include_oi=False)
                f = frame(symbol, higher, bars)
                self.cache[key] = f
                if higher == "1d":
                    weeks = closed_weeks(bars)
                    self.cache.pop((symbol, "1w"), None)
                    if len(weeks) >= 4:
                        self.cache[symbol, "1w"] = frame(symbol, "1w", weeks)
            if higher == "1d":
                week = self.cache.get((symbol, "1w"))
                if week and 0 <= end - week.close_ms < 7 * step:
                    frames.append(week)
            if higher != tf:
                frames.append(f)
        return Context(tuple(frames), tuple(missing))
