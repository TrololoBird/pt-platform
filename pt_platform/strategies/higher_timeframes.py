"""Same-symbol structural context as of a closed Futures candle."""

from dataclasses import asdict, dataclass

import numpy as np

from pt_platform.core.types import TF_MS, Timeframe
from pt_platform.indicators.common import OHLCVArrays, atr_wilder, ema, rsi_wilder
from pt_platform.indicators.divergences import RSITrendline, rsi_trendline_last
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityPrefix,
    LiquidityZone,
    compute_liquidity_detector,
    prepare_liquidity_prefix,
)
from pt_platform.indicators.profile_context import closed_weeks, successive_lows
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import CANONICAL_CALC_WINDOW, load_market_snapshot


@dataclass(frozen=True, slots=True)
class Frame:
    tf: str
    close_ms: int
    trend: int
    zones: tuple[LiquidityZone, ...] = ()
    new_lows: bool = False
    rsi: RSITrendline | None = None
    displacement_atr: float = 0.0
    reactions: tuple[str, ...] = ()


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
                    reactions=f.reactions,
                    rsi=asdict(f.rsi) if f.rsi else None,
                    displacement_atr=f.displacement_atr,
                )
                for f in self.display or self.frames
            ],
        }


def frame(
    symbol: str, tf: str, bars: OHLCVArrays, liquidity: LiquidityDetectorResult | None = None
) -> Frame:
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
    result = liquidity or compute_liquidity_detector(bars, symbol=symbol, tf=tf)
    zones = tuple(
        z
        for z in result.zones
        if z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP") and z.kind != "WICK_REJECTION"
    )
    line = (
        rsi_trendline_last(rsi_wilder(close, 14), close, tf) if tf in ("1h", "4h", "1d") else None
    )
    # Reactions consume levels, so inspect the full lifecycle before filtering active zones.
    reactions = tuple(sorted({
        z.direction for z in result.zones
        if z.state == "MITIGATED" and z.swept_idx is not None and z.swept_idx >= len(close)-2
        and z.kind != "WICK_REJECTION" and z.construct != "PP_EARLY"
    }))
    return Frame(
        tf,
        int(bars.close_ts[-1]),
        trend,
        zones,
        tf == "1d" and successive_lows(bars.low),
        line,
        displacement,
        reactions,
    )


@dataclass(frozen=True, slots=True)
class _ClosedContext:
    open_ts: int
    liquidity: LiquidityDetectorResult
    native: Frame
    week: Frame | None


class HTFContextCache:
    """Key each symbol and TF by the latest closed bar’s open time. Older reads never evict it."""

    def __init__(self) -> None:
        self._latest: dict[tuple[str, Timeframe], _ClosedContext] = {}

    def get(self, symbol: str, tf: Timeframe, open_ts: int) -> _ClosedContext | None:
        cached = self._latest.get((symbol, tf))
        return cached if cached and cached.open_ts == open_ts else None

    def compute(
        self, symbol: str, tf: Timeframe, bars: OHLCVArrays, prefix: LiquidityPrefix | None = None
    ) -> _ClosedContext:
        start = int(bars.open_ts[-1])
        previous = self._latest.get((symbol, tf))
        if previous and previous.open_ts == start:
            return previous
        liquidity = compute_liquidity_detector(bars, symbol=symbol, tf=tf, prefix=prefix)
        native = frame(symbol, tf, bars, liquidity)
        week = None
        if tf == "1d":
            weeks = closed_weeks(bars)
            if len(weeks) >= 4:
                assert weeks.close_ts is not None
                if previous and previous.week and previous.week.close_ms == int(weeks.close_ts[-1]):
                    week = previous.week
                else:
                    week = frame(symbol, "1w", weeks)
        result = _ClosedContext(start, liquidity, native, week)
        if previous is None or start > previous.open_ts:
            self._latest[symbol, tf] = result
        return result


class HigherTimeframes:
    """Cache only the last closed snapshot per instrument and TF, never an unfinished candle."""

    def __init__(self, db: DBWriter | ReadOnlyPool) -> None:
        self.db = db
        self.cache = HTFContextCache()
        self._prefix: dict[tuple[str, Timeframe], LiquidityPrefix] = {}

    def prepare_next(self, symbol: str, tf: Timeframe) -> None:
        snap = load_market_snapshot(
            self.db,
            symbol,
            tf,
            limit=CANONICAL_CALC_WINDOW - 1,
            include_oi=False,
            include_force_orders=False,
        )
        if snap is not None:
            self._prefix[symbol, tf] = prepare_liquidity_prefix(
                OHLCVArrays.from_snapshot(snap, include_oi=False), symbol=symbol, tf=tf
            )

    def warm(self, symbol: str, as_of_close_ms: int) -> Context:
        """Prime all required 15m dependencies from closed bars up to the inclusive cutoff."""
        return self.load(symbol, "15m", as_of_close_ms)

    def native_liquidity(
        self, symbol: str, tf: Timeframe, bars: OHLCVArrays
    ) -> LiquidityDetectorResult:
        """Share canonical closed native calculations with lower-TF evaluations in either order."""
        prefix = self._prefix.pop((symbol, tf), None)
        if (
            tf not in ("1h", "4h", "1d")
            or len(bars) < 20
            or bars.close_ts is None
            or bars.close_ts[-1] != bars.open_ts[-1] + TF_MS[tf] - 1
            or np.any(np.diff(bars.open_ts[-20:]) != TF_MS[tf])
        ):
            return compute_liquidity_detector(bars, symbol=symbol, tf=tf, prefix=prefix)
        return self.cache.compute(symbol, tf, bars, prefix).liquidity

    def intermediate(self, symbol: str, tf: Timeframe, close_ms: int) -> tuple[LiquidityZone, ...]:
        """Load TF-1 only after an entry and the primary target pass risk checks."""
        lower: dict[str, Timeframe] = {"1d": "4h", "4h": "1h", "1h": "15m", "15m": "5m"}
        native = lower[tf]
        cached = self.cache.get(symbol, native, close_ms + 1 - TF_MS[native])
        if cached:
            return cached.liquidity.zones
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
        return self.native_liquidity(symbol, native, bars).zones

    def load(self, symbol: str, tf: Timeframe, close_ms: int) -> Context:
        frames: list[Frame] = []
        display: list[Frame] = []
        missing: list[str] = []
        native: tuple[Timeframe, ...] = ("1d", "4h", "1h")
        for higher in native:
            required = TF_MS[higher] > TF_MS[tf] or higher == "1d"
            step = TF_MS[higher]
            end = (close_ms + 1) // step * step - 1
            cached = self.cache.get(symbol, higher, end + 1 - step)
            if cached is None:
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
                    or int(snap.open_ts[-1]) != end + 1 - step
                    or int(snap.close_ts[-1]) != end
                    or np.any(np.diff(snap.open_ts[-20:]) != step)
                ):
                    if required:
                        missing.append(higher)
                    continue
                bars = OHLCVArrays.from_snapshot(snap, include_oi=False)
                cached = self.cache.compute(symbol, higher, bars)
            f = cached.native
            if higher == "1d":
                week = cached.week
                if week and 0 <= end - week.close_ms < 7 * step:
                    frames.append(week)
                    display.append(week)
            display.append(f)
            if TF_MS[higher] > TF_MS[tf]:
                frames.append(f)
        return Context(tuple(frames), tuple(missing), tuple(display))
