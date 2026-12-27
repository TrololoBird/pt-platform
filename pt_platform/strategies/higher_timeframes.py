"""Same-symbol structural context as of a closed Futures candle."""

import hashlib
import logging
import math
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from typing import Any, Literal

import numpy as np

from pt_platform.core.json_codec import JSONDecodeError, dumps_str, loads
from pt_platform.core.types import TF_MS, Timeframe
from pt_platform.indicators.common import OHLCVArrays, rsi_wilder
from pt_platform.indicators.divergences import RSITrendline, rsi_trendline_last
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityPrefix,
    LiquidityZone,
    compute_liquidity_detector,
    prepare_liquidity_prefix,
)
from pt_platform.indicators.profile_context import closed_weeks, course_factors
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import (
    CANONICAL_CALC_WINDOW,
    load_frvp_source_bars,
    load_market_snapshot,
)
from pt_platform.storage.structural_zones import sync_structural_zones

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Frame:
    tf: str
    close_ms: int
    zones: tuple[LiquidityZone, ...] = ()
    rsi: RSITrendline | None = None
    reactions: tuple[str, ...] = ()
    bb_squeeze: bool | None = None
    structural_trend: Literal["BULL", "BEAR", "NEUTRAL"] = "NEUTRAL"


_TF_NEXT: dict[str, str] = {"5m": "15m", "15m": "1h", "1h": "4h", "4h": "1d", "1d": "1w"}


def _pp_structural_trend(zones: Sequence[LiquidityZone]) -> Literal["BULL", "BEAR", "NEUTRAL"]:
    """Determine HTF directional bias from the latest non-chopped confirmed PP."""
    confirmed = [
        z
        for z in zones
        if (
            z.kind == "PP"
            and z.construct != "PP_EARLY"
            and z.state not in ("CHOPPED", "INVALIDATED")
        )
    ]
    if not confirmed:
        return "NEUTRAL"
    latest = max(confirmed, key=lambda z: (z.confirmed_idx, z.confirmed_ts))
    return latest.direction


def htf_structural_trend(ctx: Context, tf: str) -> Literal["BULL", "BEAR", "NEUTRAL"]:
    """Structural trend on TF+1 using closed HTF frames only."""
    next_tf = _TF_NEXT.get(tf)
    if next_tf is None:
        return "NEUTRAL"
    for f in ctx.frames:
        if f.tf == next_tf:
            if f.structural_trend in ("BULL", "BEAR"):
                return f.structural_trend
            return _pp_structural_trend(f.zones)
    return "NEUTRAL"


def _levels(f: Frame) -> list[tuple[str, float, float]]:
    return [
        (z.construct, z.bottom if z.kind == "PP" else z.poc, z.top if z.kind == "PP" else z.poc)
        for z in f.zones
        if z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
        and z.first_touch_idx is None
        and z.construct != "PP_EARLY"
        and z.kind != "WICK_REJECTION"
    ]


def _nearest(
    frames: Mapping[str, Sequence[tuple[str, float, float] | list[Any]]], price: float
) -> dict[str, dict[str, Any]]:
    if not math.isfinite(price) or price <= 0:
        return {}
    levels: dict[str, dict[str, Any]] = {}
    for tf, items in frames.items():
        for structure, low, high in items:
            if low <= price <= high:
                continue
            p = low if low > price else high
            side = "above" if p > price else "below"
            d = abs(p - price) / price * 100
            if side not in levels or d < levels[side]["distance_pct"]:
                levels[side] = dict(tf=tf, structure=structure, price=p, distance_pct=d)
    return levels


def cached_summary(
    db: ReadOnlyPool, symbol: str, tf: Timeframe, end: int, price: float
) -> dict[str, Any]:
    """Delivery reads the collector's closed projections only, including before a first trace."""
    frames = []
    levels = {}
    missing = []
    for higher in ("1w", "1d", "4h", "1h"):
        step = 7 * TF_MS["1d"] if higher == "1w" else TF_MS[higher]
        row = db.fetchone(
            """SELECT payload_json FROM htf_cache
           WHERE symbol=? AND tf=? AND close_ms<=? AND close_ms>? ORDER BY close_ms DESC LIMIT 1""",
            (symbol, higher, end, end - step),
        )
        if row:
            try:
                item = loads(row[0])
            except JSONDecodeError:
                LOGGER.warning("Invalid cached HTF JSON for %s %s", symbol, higher)
                item = None
            if isinstance(item, dict):
                points = item.get("points")
                if isinstance(points, list) and all(
                    isinstance(point, (list, tuple))
                    and len(point) == 3
                    and isinstance(point[0], str)
                    and all(isinstance(v, (int, float)) and math.isfinite(v) for v in point[1:])
                    for point in points
                ):
                    item.pop("points")
                    frames.append(item)
                    if step > TF_MS[tf]:
                        levels[higher] = points
                    continue
            LOGGER.warning("Invalid cached HTF projection for %s %s", symbol, higher)
        if higher != "1w" and step > TF_MS[tf]:
            missing.append(higher)
    return dict(frames=frames, missing=missing, map=_nearest(levels, price))


@dataclass(frozen=True, slots=True)
class Context:
    frames: tuple[Frame, ...] = ()
    missing: tuple[str, ...] = ()
    display: tuple[Frame, ...] = ()

    def level_map(self, price: float) -> dict[str, dict[str, Any]]:
        return _nearest({f.tf: _levels(f) for f in self.frames}, price)

    def summary(self, price: float | None = None) -> dict[str, object]:
        return {
            **({"map": self.level_map(price)} if price and price > 0 else {}),
            "missing": list(self.missing),
            "frames": [
                dict(
                    tf=f.tf,
                    close_ms=f.close_ms,
                    levels=len(f.zones),
                    reactions=f.reactions,
                    rsi=asdict(f.rsi) if f.rsi else None,
                    bb_squeeze=f.bb_squeeze,
                    structural_trend=f.structural_trend,
                )
                for f in self.display or self.frames
            ],
        }


def frame(
    symbol: str, tf: str, bars: OHLCVArrays, liquidity: LiquidityDetectorResult | None = None
) -> Frame:
    if not len(bars):
        raise ValueError("Closed frame requires bars")
    if bars.close_ts is None:
        raise ValueError("Closed frame requires close timestamps")
    close = bars.close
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
    reactions = tuple(
        sorted(
            {
                z.direction
                for z in result.zones
                if z.state == "MITIGATED"
                and z.swept_idx is not None
                and z.swept_idx >= len(close) - 2
                and z.kind != "WICK_REJECTION"
                and z.construct != "PP_EARLY"
            }
        )
    )
    bb_squeeze = (
        bool(course_factors(close).squeeze[-1]) if tf == "1d" and len(close) >= 119 else None
    )
    return Frame(
        tf,
        int(bars.close_ts[-1]),
        zones,
        line,
        reactions,
        bb_squeeze,
        _pp_structural_trend(result.zones),
    )


def _bars_digest(bars: OHLCVArrays) -> bytes:
    digest = hashlib.blake2b(digest_size=16)
    for values in (
        bars.open_ts, bars.close_ts, bars.open, bars.high, bars.low, bars.close, bars.volume
    ):
        if values is not None:
            digest.update(values.tobytes())
    return digest.digest()


@dataclass(frozen=True, slots=True)
class _ClosedContext:
    open_ts: int
    count: int
    first_open_ts: int
    liquidity: LiquidityDetectorResult
    native: Frame
    week: Frame | None
    bars_digest: bytes
    frvp_sig: bytes = b""


class HTFContextCache:
    """Key each symbol and TF by the latest closed bar’s open time. Older reads never evict it."""

    def __init__(self) -> None:
        self._latest: dict[tuple[str, Timeframe], _ClosedContext] = {}

    def get(self, symbol: str, tf: Timeframe, open_ts: int) -> _ClosedContext | None:
        cached = self._latest.get((symbol, tf))
        return cached if cached and cached.open_ts == open_ts else None

    def store_if_newer(self, symbol: str, tf: Timeframe, ctx: _ClosedContext) -> bool:
        """Store context unless a strictly newer closed bar is already cached."""
        previous = self._latest.get((symbol, tf))
        if previous is not None and ctx.open_ts < previous.open_ts:
            return False
        self._latest[(symbol, tf)] = ctx
        return True

    def invalidate(self, symbol: str, tf: Timeframe | None = None) -> None:
        if tf is None:
            for key in [k for k in self._latest if k[0] == symbol]:
                self._latest.pop(key, None)
            return
        self._latest.pop((symbol, tf), None)

    def compute(
        self, symbol: str, tf: Timeframe, bars: OHLCVArrays, prefix: LiquidityPrefix | None = None
    ) -> _ClosedContext:
        if not len(bars):
            raise ValueError("Closed context requires bars")
        start = int(bars.open_ts[-1])
        count = len(bars)
        first_open = int(bars.open_ts[0])
        digest = _bars_digest(bars)
        previous = self._latest.get((symbol, tf))
        if (
            previous
            and previous.open_ts == start
            and previous.count == count
            and previous.first_open_ts == first_open
            and previous.bars_digest == digest
        ):
            return previous
        liquidity = compute_liquidity_detector(bars, symbol=symbol, tf=tf, prefix=prefix)
        native = frame(symbol, tf, bars, liquidity)
        week = None
        if tf == "1d":
            weeks = closed_weeks(bars)
            if len(weeks) >= 4:
                if weeks.close_ts is None:
                    raise ValueError("Closed weeks require close timestamps")
                week = frame(symbol, "1w", weeks)
        result = _ClosedContext(start, count, first_open, liquidity, native, week, digest)
        if previous is None or start >= previous.open_ts:
            self._latest[symbol, tf] = result
        return result


class HigherTimeframes:
    """Cache only the last closed snapshot per instrument and TF, never an unfinished candle."""

    def __init__(self, db: DBWriter | ReadOnlyPool) -> None:
        self.db = db
        self.cache = HTFContextCache()
        self._prefix: dict[tuple[str, Timeframe], LiquidityPrefix] = {}

    def invalidate(self, symbol: str, tf: Timeframe | None = None) -> None:
        """Drop in-memory and persisted HTF projections for `(symbol, tf)` after history heal."""
        self.cache.invalidate(symbol, tf)
        if tf is None:
            for key in [k for k in self._prefix if k[0] == symbol]:
                self._prefix.pop(key, None)
        else:
            self._prefix.pop((symbol, tf), None)
        if isinstance(self.db, DBWriter):
            with self.db.transaction() as conn:
                if tf is None:
                    conn.execute("DELETE FROM htf_cache WHERE symbol = ?", (symbol,))
                elif tf == "1d":
                    conn.execute(
                        "DELETE FROM htf_cache WHERE symbol = ? AND tf IN ('1d', '1w')", (symbol,)
                    )
                else:
                    conn.execute(
                        "DELETE FROM htf_cache WHERE symbol = ? AND tf = ?", (symbol, tf)
                    )

    def _compute(
        self, symbol: str, tf: Timeframe, bars: OHLCVArrays, prefix: LiquidityPrefix | None = None
    ) -> _ClosedContext:
        if not len(bars):
            raise ValueError("Closed context requires bars")
        previous = self.cache.get(symbol, tf, int(bars.open_ts[-1]))
        if (
            previous
            and previous.count == len(bars)
            and previous.first_open_ts == int(bars.open_ts[0])
            and previous.bars_digest == _bars_digest(bars)
        ):
            return previous
        prefix = self._matching_prefix(symbol, tf, bars, prefix)
        result = self.cache.compute(symbol, tf, bars, prefix)
        if isinstance(self.db, DBWriter):
            merged = self._merge_structural_zones(symbol, tf, bars, result.liquidity)
            if merged is not result.liquidity:
                result = replace(
                    result,
                    liquidity=merged,
                    native=frame(symbol, tf, bars, merged),
                )
                self.cache.store_if_newer(symbol, tf, result)
        self._persist_frames(symbol, result.native, result.week)
        if prefix is not None and self._prefix.get((symbol, tf)) is prefix:
            self._prefix.pop((symbol, tf))
        return result

    def _persist_frames(self, symbol: str, native: Frame, week: Frame | None) -> None:
        if not isinstance(self.db, DBWriter):
            return
        with self.db.transaction() as conn:
            for f in (native, week):
                if f is not None:
                    payload = dict(
                        tf=f.tf,
                        close_ms=f.close_ms,
                        levels=len(f.zones),
                        points=_levels(f),
                        reactions=f.reactions,
                        rsi=asdict(f.rsi) if f.rsi else None,
                        bb_squeeze=f.bb_squeeze,
                        structural_trend=f.structural_trend,
                    )
                    conn.execute(
                        "INSERT OR REPLACE INTO htf_cache VALUES (?,?,?,?)",
                        (symbol, f.tf, f.close_ms, dumps_str(payload)),
                    )

    @staticmethod
    def _matching_prefix(
        symbol: str, tf: Timeframe, bars: OHLCVArrays, prefix: LiquidityPrefix | None
    ) -> LiquidityPrefix | None:
        """Only consume the prepared prefix on a matching closed extension."""
        if (
            prefix is None
            or len(bars) <= 1
            or prefix.identity != ("futures", symbol, tf)
            or bars.close_ts is None
            or bars.close_ts[-1] != bars.open_ts[-1] + TF_MS[tf] - 1
            or np.any(np.diff(bars.open_ts[-20:]) != TF_MS[tf])
        ):
            return None
        inputs = tuple(
            a[:-1].tobytes()
            for a in (bars.open_ts, bars.open, bars.high, bars.low, bars.close, bars.volume)
        )
        return prefix if inputs == prefix.inputs else None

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

    def _merge_structural_zones(
        self, symbol: str, tf: Timeframe, bars: OHLCVArrays, liq: LiquidityDetectorResult
    ) -> LiquidityDetectorResult:
        if len(bars) == 0 or not isinstance(self.db, DBWriter):
            return liq
        last_close = (
            int(bars.close_ts[-1])
            if bars.close_ts is not None
            else int(bars.open_ts[-1]) + TF_MS[tf] - 1
        )
        restored = sync_structural_zones(self.db, symbol, tf, liq, bars, now_ms=last_close)
        if not restored:
            return liq
        existing_ids = {z.zone_id for z in liq.zones}
        fresh_restored = tuple(z for z in restored if z.zone_id not in existing_ids)
        if not fresh_restored:
            return liq
        bull = liq.active_bull_count.copy()
        bear = liq.active_bear_count.copy()
        mit = liq.mitigated_signal.copy()
        for z in fresh_restored:
            if z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP"):
                if z.direction == "BULL":
                    bull[-1] += 1
                else:
                    bear[-1] += 1
            elif z.state == "MITIGATED":
                mit[-1] = True
        return replace(
            liq,
            zones=fresh_restored + liq.zones,
            active_bull_count=bull,
            active_bear_count=bear,
            mitigated_signal=mit,
        )

    def native_liquidity(
        self, symbol: str, tf: Timeframe, bars: OHLCVArrays, *, tick_size: float = 0.0
    ) -> LiquidityDetectorResult:
        """Share canonical closed native calculations with lower-TF evaluations in either order."""
        res = self._native_liquidity_raw(symbol, tf, bars, tick_size=tick_size)
        return self._merge_structural_zones(symbol, tf, bars, res)

    def _native_liquidity_raw(
        self, symbol: str, tf: Timeframe, bars: OHLCVArrays, *, tick_size: float = 0.0
    ) -> LiquidityDetectorResult:
        prefix = self._prefix.get((symbol, tf))
        vol_bars: OHLCVArrays | None = None
        vol_tf = ""
        if tf in ("15m", "1h", "4h", "1d") and len(bars) > 0 and bars.close_ts is not None:
            vol_bars, vol_tf = load_frvp_source_bars(
                self.db,
                symbol,
                tf,
                min_open_ts=int(bars.open_ts[0]),
                max_close_ts=int(bars.close_ts[-1]),
            )
        if (
            tf not in ("1h", "4h", "1d")
            or len(bars) < 20
            or bars.close_ts is None
            or bars.close_ts[-1] != bars.open_ts[-1] + TF_MS[tf] - 1
            or np.any(np.diff(bars.open_ts[-20:]) != TF_MS[tf])
        ):
            matching = (
                self._matching_prefix(symbol, tf, bars, prefix)
                if vol_bars is None and tick_size <= 0.0
                else None
            )
            result = compute_liquidity_detector(
                bars,
                symbol=symbol,
                tf=tf,
                prefix=matching,
                volume_bars=vol_bars,
                volume_source_tf=vol_tf,
                tick_size=tick_size,
            )
            if matching is not None and self._prefix.get((symbol, tf)) is matching:
                self._prefix.pop((symbol, tf))
            return result
        if vol_bars is not None or tick_size > 0.0:
            start = int(bars.open_ts[-1])
            count = len(bars)
            first_open = int(bars.open_ts[0])
            digest = _bars_digest(bars)
            frvp_hash = hashlib.blake2b(digest, digest_size=16)
            frvp_hash.update(f"tick={float(tick_size)};vtf={vol_tf};".encode())
            if vol_bars is not None and len(vol_bars) > 0:
                for arr in (vol_bars.open_ts, vol_bars.high, vol_bars.low, vol_bars.volume):
                    frvp_hash.update(arr.tobytes())
                if vol_bars.close_ts is not None:
                    frvp_hash.update(vol_bars.close_ts.tobytes())
            frvp_sig = frvp_hash.digest()
            matched_prefix = self._matching_prefix(symbol, tf, bars, prefix)
            if matched_prefix is not None and self._prefix.get((symbol, tf)) is matched_prefix:
                self._prefix.pop((symbol, tf), None)
            cached = self.cache.get(symbol, tf, start)
            if (
                cached is not None
                and cached.count == count
                and cached.first_open_ts == first_open
                and cached.frvp_sig == frvp_sig
            ):
                return cached.liquidity
            # Recompute cleanly once for closed TF with scaled FRVP without unscaled prefix.
            liq = compute_liquidity_detector(
                bars,
                symbol=symbol,
                tf=tf,
                volume_bars=vol_bars,
                volume_source_tf=vol_tf,
                tick_size=tick_size,
            )
            native = frame(symbol, tf, bars, liq)
            week = None
            if tf == "1d":
                weeks = closed_weeks(bars)
                if len(weeks) >= 4 and weeks.close_ts is not None:
                    week = frame(symbol, "1w", weeks)
            ctx_obj = _ClosedContext(
                start, count, first_open, liq, native, week, digest, frvp_sig=frvp_sig
            )
            if self.cache.store_if_newer(symbol, tf, ctx_obj):
                self._persist_frames(symbol, native, week)
            return liq
        return self._compute(symbol, tf, bars, prefix).liquidity

    def intermediate(self, symbol: str, tf: Timeframe, close_ms: int) -> tuple[LiquidityZone, ...]:
        """Load TF-1 only after an entry and the primary target pass risk checks."""
        lower: dict[str, Timeframe] = {"1d": "4h", "4h": "1h", "1h": "15m", "15m": "5m"}
        native = lower.get(tf)
        if native is None:
            return ()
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
        if snap is None or not snap.n_bars:
            return ()
        last_close = int(snap.close_ts[-1])
        if last_close not in (close_ms, close_ms - TF_MS[native]):
            return ()
        bars = OHLCVArrays.from_snapshot(snap, include_oi=False)
        if native not in ("1h", "4h", "1d"):
            # TF-1 is not cached here. Reserve the prefix for its native evaluation.
            return compute_liquidity_detector(bars, symbol=symbol, tf=native).zones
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
                cached = self._compute(symbol, higher, bars, self._prefix.get((symbol, higher)))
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
