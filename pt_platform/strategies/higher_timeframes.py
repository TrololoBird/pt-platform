"""Same-symbol structural context as of a closed Futures candle."""

from dataclasses import asdict, dataclass

import numpy as np

from pt_platform.core.types import TF_MS, Timeframe
from pt_platform.indicators.common import OHLCVArrays, atr_wilder, ema, rsi_wilder
from pt_platform.indicators.divergences import RSITrendline, rsi_trendline_last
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
    rsi: RSITrendline | None = None
    displacement_atr: float = 0.0


@dataclass(frozen=True, slots=True)
class Context:
    frames: tuple[Frame, ...] = ()
    missing: tuple[str, ...] = ()
    display: tuple[Frame, ...] = ()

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
                    rsi=asdict(f.rsi) if f.rsi else None,
                    displacement_atr=f.displacement_atr,
                )
                for f in self.display or self.frames
            ],
        }


def frame(symbol: str, tf: str, bars: OHLCVArrays) -> Frame:
    """Impulse = directional displacement >= 1.5 prior ATR in three bars above/below EMA20."""
    assert bars.close_ts is not None
    close = bars.close
    trend = 0
    displacement = 0.0
    if len(close) >= 20:
        atr = atr_wilder(bars.high, bars.low, close)
        avg = ema(close, 20)
        sign = int(np.sign(close[-1] - close[-4]))
        displacement = float((close[-1] - close[-4]) / max(atr[-4], 1e-12))
        series = np.all(sign * (close[-3:] - bars.open[-3:]) > 0)
        breakout = (
            close[-1] > np.max(bars.high[-11:-1])
            if sign > 0
            else close[-1] < np.min(bars.low[-11:-1])
        )
        if (
            sign * displacement >= 1.5
            and (series or breakout)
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
    line = (
        rsi_trendline_last(rsi_wilder(close, 14), close, tf) if tf in ("1h", "4h", "1d") else None
    )
    return Frame(
        tf,
        int(bars.close_ts[-1]),
        trend,
        zones,
        tf == "1d" and successive_lows(bars.low),
        line,
        displacement,
    )


class HigherTimeframes:
    """Cache only the last closed snapshot per instrument and TF, never an unfinished candle."""

    def __init__(self, db: DBWriter | ReadOnlyPool) -> None:
        self.db = db
        self.cache: dict[tuple[str, str], Frame] = {}

    def intermediate(self, symbol: str, tf: Timeframe, close_ms: int) -> tuple[LiquidityZone, ...]:
        """Load TF-1 only after an entry and the primary target pass risk checks."""
        lower: dict[str, Timeframe] = {"1d": "4h", "4h": "1h", "1h": "15m", "15m": "5m"}
        native = lower[tf]
        cached = self.cache.get((symbol, native))
        if cached and cached.close_ms == close_ms:
            return cached.zones
        snap = load_market_snapshot(
            self.db,
            symbol,
            native,
            include_oi=False,
            include_force_orders=False,
            as_of_open_ts=close_ms + 1 - TF_MS[native],
        )
        if snap is None or int(snap.close_ts[-1]) != close_ms:
            return ()
        bars = OHLCVArrays.from_snapshot(snap, include_oi=False)
        return compute_liquidity_detector(bars, symbol=symbol, tf=native).zones

    def load(self, symbol: str, tf: Timeframe, close_ms: int) -> Context:
        frames: list[Frame] = []
        display: list[Frame] = []
        missing: list[str] = []
        native: tuple[Timeframe, ...] = ("1d", "4h", "1h")
        for higher in native:
            required = TF_MS[higher] > TF_MS[tf] or higher == "1d"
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
                    if required:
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
                    display.append(week)
            display.append(f)
            if TF_MS[higher] > TF_MS[tf]:
                frames.append(f)
        return Context(tuple(frames), tuple(missing), tuple(display))
