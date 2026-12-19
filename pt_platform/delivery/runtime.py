"""Read-only database runtime & indicator evaluator for pt-delivery."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException

from pt_platform.config import PlatformConfig
from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS, MarketKind, Timeframe
from pt_platform.delivery.schemas import (
    CollectorTelemetryDto,
    DivergenceDto,
    DivergencesScannerResponse,
    ExecutorTelemetryDto,
    InstrumentItem,
    PeakDumpScannerItemDto,
    PeakDumpScannerResponse,
    ReversalScannerItemDto,
    ReversalScannerResponse,
    TradeRowDto,
    TradesSummaryResponse,
)
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import DisbalanceResult, compute_disbalance_zones
from pt_platform.indicators.divergences import DivergenceResult, compute_divergences
from pt_platform.indicators.liq_heatmap import HeatmapResult, compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    compute_liquidity_detector,
)
from pt_platform.indicators.neon_channel import NeonChannelResult, compute_neon_channel
from pt_platform.indicators.peak_dump import PeakDumpResult, compute_peak_dump
from pt_platform.indicators.reversal_zones import ReversalZonesResult, compute_reversal_zones
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import (
    CANONICAL_CALC_WINDOW,
    load_market_snapshot,
    load_spot_market_snapshot,
)
from pt_platform.storage.schemas import DELIVERY_SCHEMA_SQL, migrate_delivery_schema


@dataclass(slots=True)
class IndicatorBundle:
    """Shared canonical 500-bar indicator computation cached by (symbol, market, tf, close_ts)."""

    symbol: str
    market: MarketKind
    tf: str
    bar_open_ts: int
    bar_close_ts: int
    calc_window: int
    ohlcv: OHLCVArrays
    oi_available: bool
    liq: LiquidityDetectorResult
    hm: HeatmapResult
    neon: NeonChannelResult
    disb: DisbalanceResult
    div: DivergenceResult
    pd_res: PeakDumpResult
    rev: ReversalZonesResult | None = None


class DeliveryRuntime:
    """Holds read-only pools for market/execution DBs and single-writer for delivery.db."""

    def __init__(self, config: PlatformConfig) -> None:
        self.cfg = config
        self.market_pool = ReadOnlyPool(config.dbs.market_db, pool_size=6)
        # Dedicated fast RO pool for /api/health so heavy scanners never delay health checks
        self.health_pool = ReadOnlyPool(config.dbs.market_db, pool_size=2)
        self.execution_pool: ReadOnlyPool | None = (
            ReadOnlyPool(config.dbs.execution_db, pool_size=2)
            if config.dbs.execution_db.is_file()
            else None
        )
        self.delivery_writer = DBWriter(config.dbs.delivery_db)
        self.delivery_writer.init_schema(DELIVERY_SCHEMA_SQL, migrate_fn=migrate_delivery_schema)
        # Scanner caches keyed by TF's latest close_ts (not global data_version!)
        self._div_cache: dict[tuple[int, str, int], DivergencesScannerResponse] = {}
        self._pd_cache: dict[tuple[int, str, int], PeakDumpScannerResponse] = {}
        self._rev_cache: dict[tuple[int, int], ReversalScannerResponse] = {}
        self._ind_cache: dict[tuple[str, str, str, int, int], IndicatorBundle] = {}
        self._inst_cache: dict[tuple[str, bool, bool, int], tuple[float, list[InstrumentItem]]] = {}
        self._counts_cache: tuple[float, int, int] = (0.0, 0, 0)
        self._div_lock = threading.Lock()
        self._pd_lock = threading.Lock()
        self._rev_lock = threading.Lock()
        self._ind_lock = threading.Lock()
        self._exec_lock = threading.Lock()

    def ensure_execution_pool(self) -> None:
        """Lazily open execution.db RO pool if the file appeared after startup."""
        if self.execution_pool is not None:
            return
        with self._exec_lock:
            if self.execution_pool is None and self.cfg.dbs.execution_db.is_file():
                self.execution_pool = ReadOnlyPool(self.cfg.dbs.execution_db, pool_size=2)

    def close(self) -> None:
        self.market_pool.close()
        self.health_pool.close()
        if self.execution_pool is not None:
            self.execution_pool.close()
        self.delivery_writer.close()

    def load_market_counts(self) -> tuple[int, int]:
        """Return cached `(symbols_count, candles_count)` (15s TTL avoids 1.5M-row scans)."""
        now_s = time.monotonic()
        if (now_s - self._counts_cache[0]) < 15.0 and self._counts_cache[0] > 0.0:
            return self._counts_cache[1], self._counts_cache[2]
        sym_row = self.health_pool.fetchone("SELECT COUNT(*) AS cnt FROM instruments;")
        can_row = self.health_pool.fetchone("SELECT COUNT(*) AS cnt FROM candles;")
        syms = int(sym_row["cnt"]) if sym_row is not None else 0
        cans = int(can_row["cnt"]) if can_row is not None else 0
        self._counts_cache = (now_s, syms, cans)
        return syms, cans

    def load_telegram_queue_counts(self) -> tuple[int, int]:
        """Return `(pending, failed)` counts from delivery.db tg_outbox."""
        try:
            row = self.delivery_writer.fetchone(
                """
                SELECT
                    SUM(CASE WHEN status = 'PENDING' THEN 1 ELSE 0 END) AS p_cnt,
                    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS f_cnt
                FROM tg_outbox;
                """
            )
            if row is None:
                return 0, 0
            return int(row["p_cnt"] or 0), int(row["f_cnt"] or 0)
        except Exception:
            return 0, 0

    def get_plan_execution_status(self, plan_id: str) -> str | None:
        """Look up consumed status of *plan_id* in execution.db (RO)."""
        self.ensure_execution_pool()
        if self.execution_pool is None:
            return None
        try:
            row = self.execution_pool.fetchone(
                "SELECT status FROM consumed_plans WHERE plan_id = ? LIMIT 1;",
                (plan_id,),
            )
            return str(row["status"]) if row is not None else None
        except Exception:
            return None

    def _tf_latest_open_ts(self, tf: str) -> int:
        row = self.market_pool.fetchone(
            "SELECT MAX(open_ts) AS mx FROM candles WHERE tf = ?;",
            (tf,),
        )
        return int(row["mx"]) if row is not None and row["mx"] is not None else 0

    def _spot_1d_latest_open_ts(self) -> int:
        try:
            row = self.market_pool.fetchone("SELECT MAX(open_ts) AS mx FROM spot_candles_1d;")
            return int(row["mx"]) if row is not None and row["mx"] is not None else 0
        except Exception:
            return 0

    def load_last_bar_age_ms(self) -> int:
        # Use indexed MAX(open_ts) on idx_candles_tf_ts (O(log N) < 1ms instead of 200k-row scan)
        row = self.health_pool.fetchone("SELECT MAX(open_ts) AS mx FROM candles WHERE tf = '5m';")
        mx_open = int(row["mx"]) if row is not None and row["mx"] is not None else 0
        if mx_open > 0:
            mx_close = mx_open + TF_MS["5m"] - 1
            return max(int(time.time() * 1000) - mx_close, 0)
        row = self.health_pool.fetchone("SELECT MAX(open_ts) AS mx FROM candles WHERE tf = '1h';")
        mx_open = int(row["mx"]) if row is not None and row["mx"] is not None else 0
        if mx_open <= 0:
            return 0
        return max(int(time.time() * 1000) - (mx_open + TF_MS["1h"] - 1), 0)

    def load_collector_telemetry(self) -> CollectorTelemetryDto:
        try:
            row = self.health_pool.fetchone("SELECT * FROM collector_health WHERE id = 1;")
        except Exception:
            return CollectorTelemetryDto()
        if row is None:
            return CollectorTelemetryDto()
        keys = set(row.keys())
        errs: dict[str, int] = {}
        try:
            raw_err = loads(str(row["runtime_errors_json"] or "{}"))
            if isinstance(raw_err, dict):
                errs = {str(k): int(v) for k, v in raw_err.items()}
        except Exception:
            errs = {}
        tf_closes: dict[str, int] = {}
        if "tf_last_close_json" in keys:
            try:
                raw_tf = loads(str(row["tf_last_close_json"] or "{}"))
                if isinstance(raw_tf, dict):
                    tf_closes = {str(k): int(v) for k, v in raw_tf.items()}
            except Exception:
                tf_closes = {}
        tf_batch: dict[str, dict[str, int]] = {}
        if "tf_batch_state_json" in keys:
            try:
                raw_bs = loads(str(row["tf_batch_state_json"] or "{}"))
                if isinstance(raw_bs, dict):
                    tf_batch = {
                        str(k): {str(sk): int(sv) for sk, sv in v.items()}
                        for k, v in raw_bs.items()
                        if isinstance(v, dict)
                    }
            except Exception:
                tf_batch = {}
        ob_status: dict[str, Any] = {}
        if "orderbook_status_json" in keys:
            try:
                raw_ob = loads(str(row["orderbook_status_json"] or "{}"))
                if isinstance(raw_ob, dict):
                    ob_status = raw_ob
            except Exception:
                ob_status = {}
        return CollectorTelemetryDto(
            updated_at_ms=int(row["updated_at_ms"]),
            ws_shards_connected=int(row["ws_shards_connected"]),
            ws_shards_total=int(row["ws_shards_total"]),
            ws_reconnects=int(row["ws_reconnects"]),
            cpu_pct=float(row["cpu_pct"]),
            loop_lag_p95_ms=float(row["loop_lag_p95_ms"]),
            loop_lag_max_ms=float(row["loop_lag_max_ms"]),
            gc_pause_max_ms=float(row["gc_pause_max_ms"]),
            last_exchange_event_ms=int(row["last_exchange_event_ms"]),
            backfill_complete=bool(row["backfill_complete"]),
            degraded=bool(row["degraded"]),
            wal_checkpoint={
                "busy": int(row["wal_busy"]),
                "log": int(row["wal_log"]),
                "checkpointed": int(row["wal_checkpointed"]),
            },
            runtime_errors=errs,
            spot_1d_ready=bool(row["spot_1d_ready"]) if "spot_1d_ready" in keys else False,
            spot_symbols_total=(
                int(row["spot_symbols_total"]) if "spot_symbols_total" in keys else 0
            ),
            tf_last_close_ms=tf_closes,
            tf_batch_state=tf_batch,
            orderbook_status=ob_status,
        )

    def load_executor_telemetry(self) -> ExecutorTelemetryDto:
        self.ensure_execution_pool()
        if self.execution_pool is None:
            return ExecutorTelemetryDto(status="OFFLINE", mode="UNKNOWN")
        try:
            row = self.execution_pool.fetchone("SELECT * FROM executor_heartbeat WHERE id = 1;")
        except Exception:
            return ExecutorTelemetryDto(status="OFFLINE", mode="UNKNOWN")
        if row is None:
            return ExecutorTelemetryDto(status="OFFLINE", mode="UNKNOWN")
        updated_ms = int(row["updated_at_ms"])
        now_ms = int(time.time() * 1000)
        is_online = (now_ms - updated_ms) <= 30_000
        return ExecutorTelemetryDto(
            status="ONLINE" if is_online else "OFFLINE",
            mode=str(row["mode"]),
            reconciled=bool(row["reconciled"]),
            last_reconcile_ms=int(row["last_reconcile_ms"]),
            ws_orders_ok=bool(row["ws_orders_ok"]),
            ws_positions_ok=bool(row["ws_positions_ok"]),
            position_mode_synced=bool(row["position_mode_synced"]),
            free_balance_usdt=float(row["free_balance_usdt"]),
            updated_at_ms=updated_ms,
            last_error=str(row["last_error"] or ""),
        )

    def load_instruments(
        self,
        *,
        q: str,
        bingx_only: bool,
        limit: int,
        vst_only: bool = False,
    ) -> list[InstrumentItem]:
        q_norm = q.strip().upper()
        cache_key = (q_norm, bingx_only, vst_only, limit)
        now_s = time.monotonic()
        hit = self._inst_cache.get(cache_key)
        if hit is not None and (now_s - hit[0]) < 5.0:
            return hit[1]

        spot_set: set[str] = set()
        try:
            s_rows = self.market_pool.fetchall(
                "SELECT futures_symbol FROM spot_instruments WHERE is_active = 1 "
                "AND futures_symbol IS NOT NULL;"
            )
            spot_set = {str(r["futures_symbol"]) for r in s_rows}
        except Exception:
            spot_set = set()

        sql = """
            SELECT i.symbol, i.exchange_id, i.base, i.quote,
                   COALESCE(lq.volume_24h_usdt, i.volume_24h_usdt) AS volume_24h_usdt,
                   i.tradable_on_bingx, i.tradable_on_bingx_live, i.tradable_on_bingx_vst,
                   i.price_precision, lq.last_price, lq.price_change_pct_24h
            FROM instruments i
            LEFT JOIN latest_quotes lq ON lq.symbol = i.symbol
            WHERE i.is_active = 1
        """
        params: list[object] = []
        if vst_only:
            sql += " AND i.tradable_on_bingx_vst = 1"
        elif bingx_only:
            sql += " AND i.tradable_on_bingx = 1"
        if q_norm:
            sql += " AND (UPPER(i.symbol) LIKE ? OR UPPER(i.exchange_id) LIKE ?)"
            like = f"%{q_norm}%"
            params.extend([like, like])
        sql += " ORDER BY i.tradable_on_bingx_vst DESC, i.volume_24h_usdt DESC LIMIT ?;"
        params.append(limit)
        try:
            rows = self.market_pool.fetchall(sql, params)
        except Exception:
            # Fallback if market.db is still on v3 before collector migration
            sql_v3 = sql.replace(
                "COALESCE(lq.volume_24h_usdt, i.volume_24h_usdt) AS volume_24h_usdt,",
                "i.volume_24h_usdt,",
            ).replace(
                "lq.last_price, lq.price_change_pct_24h",
                "NULL AS last_price, NULL AS price_change_pct_24h",
            ).replace(
                "LEFT JOIN latest_quotes lq ON lq.symbol = i.symbol",
                "",
            )
            rows = self.market_pool.fetchall(sql_v3, params)
        result = [
            InstrumentItem(
                symbol=str(r["symbol"]),
                exchange_id=str(r["exchange_id"]),
                base=str(r["base"]),
                quote=str(r["quote"]),
                volume_24h_usdt=float(r["volume_24h_usdt"]),
                tradable_on_bingx=bool(r["tradable_on_bingx"]),
                tradable_on_bingx_live=bool(r["tradable_on_bingx_live"]),
                tradable_on_bingx_vst=bool(r["tradable_on_bingx_vst"]),
                has_spot_1d=str(r["symbol"]) in spot_set,
                price_precision=int(r["price_precision"]),
                last_price=float(r["last_price"]) if r["last_price"] is not None else None,
                price_change_pct_24h=(
                    float(r["price_change_pct_24h"])
                    if r["price_change_pct_24h"] is not None
                    else None
                ),
            )
            for r in rows
        ]
        if len(self._inst_cache) > 32:
            self._inst_cache.clear()
        self._inst_cache[cache_key] = (now_s, result)
        return result

    def load_snapshot(
        self,
        symbol: str,
        tf: str,
        limit: int = CANONICAL_CALC_WINDOW,
        *,
        market: MarketKind = "futures",
        as_of_open_ts: int | None = None,
    ) -> tuple[OHLCVArrays, list[tuple[int, float]], bool]:
        if market == "spot":
            snap = load_spot_market_snapshot(
                self.market_pool, symbol, limit=limit, as_of_open_ts=as_of_open_ts
            )
            if snap is None:
                raise HTTPException(
                    status_code=404, detail=f"No Binance Spot 1D candles for {symbol}"
                )
        else:
            tf_lit: Timeframe = tf if tf in TF_MS else "1h"  # type: ignore[assignment]
            snap = load_market_snapshot(
                self.market_pool,
                symbol,
                tf_lit,
                limit=limit,
                include_oi=True,
                include_force_orders=True,
                as_of_open_ts=as_of_open_ts,
            )
            if snap is None:
                raise HTTPException(status_code=404, detail=f"No candles for {symbol} {tf}")
        ohlcv = OHLCVArrays.from_snapshot(snap, include_oi=True)
        force_orders = [(fo.ts_ms, fo.price) for fo in snap.force_orders]
        return ohlcv, force_orders, snap.oi_available

    def get_or_compute_indicators(
        self,
        symbol: str,
        tf: str,
        *,
        market: MarketKind = "futures",
        limit: int = CANONICAL_CALC_WINDOW,
        as_of_open_ts: int | None = None,
    ) -> IndicatorBundle:
        """Compute canonical indicators ONCE per (symbol, market, tf, last_close_ts, limit)."""
        ohlcv, force_orders, oi_available = self.load_snapshot(
            symbol, tf, limit, market=market, as_of_open_ts=as_of_open_ts
        )
        last_idx = len(ohlcv) - 1
        bar_open_ts = int(ohlcv.open_ts[last_idx])
        tf_lit: Timeframe = "1d" if market == "spot" else (tf if tf in TF_MS else "1h")  # type: ignore[assignment]
        bar_close_ts = (
            int(ohlcv.close_ts[last_idx])
            if ohlcv.close_ts is not None
            else bar_open_ts + TF_MS[tf_lit] - 1
        )
        cache_key = (symbol, market, tf_lit, bar_close_ts, limit)
        cached = self._ind_cache.get(cache_key)
        if cached is not None:
            return cached

        with self._ind_lock:
            cached = self._ind_cache.get(cache_key)
            if cached is not None:
                return cached
            liq = compute_liquidity_detector(ohlcv)
            hm = compute_liq_heatmap(ohlcv, force_orders=force_orders)
            neon = compute_neon_channel(ohlcv)
            disb = compute_disbalance_zones(ohlcv)
            div = compute_divergences(ohlcv)
            pd_res = compute_peak_dump(ohlcv, oi_fresh=oi_available)
            rev = compute_reversal_zones(ohlcv) if (tf_lit == "1d" or market == "spot") else None
            bundle = IndicatorBundle(
                symbol=symbol,
                market=market,
                tf=tf_lit,
                bar_open_ts=bar_open_ts,
                bar_close_ts=bar_close_ts,
                calc_window=limit,
                ohlcv=ohlcv,
                oi_available=oi_available,
                liq=liq,
                hm=hm,
                neon=neon,
                disb=disb,
                div=div,
                pd_res=pd_res,
                rev=rev,
            )
            if len(self._ind_cache) >= 64:
                self._ind_cache.clear()
            self._ind_cache[cache_key] = bundle
            return bundle

    def load_candles_only(
        self,
        symbol: str,
        tf: str,
        limit: int = CANONICAL_CALC_WINDOW,
        *,
        market: MarketKind = "futures",
    ) -> OHLCVArrays:
        """Fast path for /api/candles (skips OI & force_orders queries)."""
        if market == "spot":
            snap = load_spot_market_snapshot(self.market_pool, symbol, limit=limit)
            if snap is None:
                raise HTTPException(
                    status_code=404, detail=f"No Binance Spot 1D candles for {symbol}"
                )
        else:
            tf_lit: Timeframe = tf if tf in TF_MS else "1h"  # type: ignore[assignment]
            snap = load_market_snapshot(
                self.market_pool,
                symbol,
                tf_lit,
                limit=limit,
                include_oi=False,
                include_force_orders=False,
            )
            if snap is None:
                raise HTTPException(status_code=404, detail=f"No candles for {symbol} {tf}")
        return OHLCVArrays.from_snapshot(snap, include_oi=False)

    def load_latest_bar_and_price(
        self, symbol: str, tf: str, *, market: MarketKind = "futures"
    ) -> dict[str, Any] | None:
        """Return unmodified last closed bar + honest live last_price (never substitutes close)."""
        if market == "spot":
            snap = load_spot_market_snapshot(self.market_pool, symbol, limit=1)
            if snap is None or snap.n_bars == 0:
                return None
            return {
                "market": "spot",
                "closed_bar": {
                    "time": int(snap.open_ts[-1]) // 1000,
                    "close_ts_ms": int(snap.close_ts[-1]),
                    "open": float(snap.open[-1]),
                    "high": float(snap.high[-1]),
                    "low": float(snap.low[-1]),
                    "close": float(snap.close[-1]),
                    "volume": float(snap.volume[-1]),
                },
                "last_price": None,
                "price_change_pct_24h": None,
                "price_ts_ms": None,
                "price_age_ms": None,
            }

        row = self.market_pool.fetchone(
            """
            SELECT open_ts, close_ts, open, high, low, close, volume
            FROM candles WHERE symbol = ? AND tf = ?
            ORDER BY open_ts DESC LIMIT 1;
            """,
            (symbol, tf),
        )
        if row is None:
            return None
        lq = None
        try:
            lq = self.market_pool.fetchone(
                """
                SELECT last_price, price_change_pct_24h, ts_ticker_ms
                FROM latest_quotes
                WHERE symbol = ?;
                """,
                (symbol,),
            )
        except Exception:
            lq = None
        if lq is None or lq["last_price"] is None:
            mc = self.market_pool.fetchone(
                """
                SELECT last_price, price_change_pct_24h, ts_ms, ts_ticker_ms FROM market_context
                WHERE symbol = ? AND last_price IS NOT NULL
                ORDER BY ts_ms DESC LIMIT 1;
                """,
                (symbol,),
            )
            lq = mc
        now_ms = int(time.time() * 1000)
        last_p: float | None = (
            float(lq["last_price"]) if lq is not None and lq["last_price"] is not None else None
        )
        pct_24h: float | None = (
            float(lq["price_change_pct_24h"])
            if lq is not None and lq["price_change_pct_24h"] is not None
            else None
        )
        raw_ts = 0
        if lq is not None:
            raw_ts = int(lq["ts_ticker_ms"] or 0)
            if raw_ts == 0 and "ts_ms" in set(lq.keys()):
                raw_ts = int(lq["ts_ms"] or 0)
        price_ts: int | None = raw_ts if raw_ts > 0 else None
        price_age: int | None = max(now_ms - raw_ts, 0) if raw_ts > 0 else None
        return {
            "market": "futures",
            "closed_bar": {
                "time": int(row["open_ts"]) // 1000,
                "close_ts_ms": int(row["close_ts"]),
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": float(row["volume"]),
            },
            "last_price": last_p,
            "price_change_pct_24h": pct_24h,
            "price_ts_ms": price_ts,
            "price_age_ms": price_age,
        }

    def _load_scan_bars(
        self, sym: str, tf: str, limit: int, *, include_oi: bool = False
    ) -> OHLCVArrays | None:
        tf_lit: Timeframe = tf if tf in TF_MS else "1h"  # type: ignore[assignment]
        snap = load_market_snapshot(
            self.market_pool, sym, tf_lit, limit=limit,
            include_oi=include_oi, include_force_orders=False,
        )
        if snap is None or snap.n_bars < 40:
            return None
        return OHLCVArrays.from_snapshot(snap, include_oi=include_oi)

    def scan_divergences(self, tf: str, limit: int) -> DivergencesScannerResponse:
        tf_ver = self._tf_latest_open_ts(tf)
        key = (tf_ver, tf, limit)
        cached = self._div_cache.get(key)
        if cached is not None:
            return cached
        with self._div_lock:
            cached = self._div_cache.get(key)
            if cached is not None:
                return cached
            tot_row = self.market_pool.fetchone(
                "SELECT COUNT(*) AS cnt FROM instruments WHERE is_active = 1;"
            )
            total_syms = int(tot_row["cnt"]) if tot_row is not None else 0
            inst_rows = self.market_pool.fetchall(
                """
                SELECT symbol FROM instruments WHERE is_active = 1
                ORDER BY tradable_on_bingx_vst DESC, volume_24h_usdt DESC LIMIT ?;
                """,
                (limit,),
            )
            items: list[DivergenceDto] = []
            scanned = 0
            for row in inst_rows:
                sym = str(row["symbol"])
                ohlcv = self._load_scan_bars(sym, tf, CANONICAL_CALC_WINDOW, include_oi=True)
                if ohlcv is None:
                    continue
                scanned += 1
                res = compute_divergences(ohlcv)
                min_confirm = max(0, len(ohlcv) - 35)
                for sig in res.signals:
                    if sig.confirmed_idx < min_confirm:
                        continue
                    items.append(
                        DivergenceDto(
                            symbol=sym, tf=tf, kind=sig.kind, metric=sig.metric,
                            pivot1_time=sig.pivot1_ts // 1000, pivot2_time=sig.pivot2_ts // 1000,
                            confirmed_time=sig.confirmed_ts // 1000,
                            price1=sig.price1, price2=sig.price2,
                            osc1=round(sig.osc1, 4), osc2=round(sig.osc2, 4),
                            strength=sig.strength,
                        )
                    )

            items.sort(key=lambda d: (d.confirmed_time, d.strength), reverse=True)
            resp = DivergencesScannerResponse(
                tf=tf,
                market="futures",
                scanned_symbols=scanned,
                total_symbols=total_syms,
                closed_bar_ts=tf_ver,
                computed_at_ms=int(time.time() * 1000),
                items=items[:200],
            )
            if len(self._div_cache) > 16:
                self._div_cache.clear()
            self._div_cache[key] = resp
            return resp

    def scan_peak_dump(self, tf: str, limit: int) -> PeakDumpScannerResponse:
        tf_ver = self._tf_latest_open_ts(tf)
        key = (tf_ver, tf, limit)
        cached = self._pd_cache.get(key)
        if cached is not None:
            return cached
        with self._pd_lock:
            cached = self._pd_cache.get(key)
            if cached is not None:
                return cached
            tot_row = self.market_pool.fetchone(
                "SELECT COUNT(*) AS cnt FROM instruments WHERE is_active = 1;"
            )
            total_syms = int(tot_row["cnt"]) if tot_row is not None else 0
            inst_rows = self.market_pool.fetchall(
                """
                SELECT symbol FROM instruments WHERE is_active = 1
                ORDER BY tradable_on_bingx_vst DESC, volume_24h_usdt DESC LIMIT ?;
                """,
                (limit,),
            )
            items: list[PeakDumpScannerItemDto] = []
            scanned = 0
            for row in inst_rows:
                sym = str(row["symbol"])
                ohlcv = self._load_scan_bars(sym, tf, CANONICAL_CALC_WINDOW, include_oi=True)
                if ohlcv is None:
                    continue
                scanned += 1
                res = compute_peak_dump(ohlcv)
                min_idx = max(0, len(ohlcv) - 12)
                for ev in reversed(res.events):
                    if ev.bar_idx < min_idx:
                        break
                    items.append(
                        PeakDumpScannerItemDto(
                            symbol=sym, tf=tf, side=ev.side, grade=ev.grade,
                            time=ev.open_ts // 1000, price=ev.price, z_dev=ev.z_dev,
                            rsi7=ev.rsi7, v_spike=ev.v_spike, status=res.status,
                        )
                    )
                    break
            items.sort(key=lambda x: (x.time, abs(x.z_dev)), reverse=True)
            resp = PeakDumpScannerResponse(
                tf=tf,
                market="futures",
                scanned_symbols=scanned,
                total_symbols=total_syms,
                closed_bar_ts=tf_ver,
                computed_at_ms=int(time.time() * 1000),
                items=items[:150],
            )
            if len(self._pd_cache) > 16:
                self._pd_cache.clear()
            self._pd_cache[key] = resp
            return resp

    def scan_reversal_zones(self, limit: int) -> ReversalScannerResponse:
        """Scan PT Зоны разворота strictly on real Binance Spot 1D candles (>= 180 bars)."""
        tf_ver = self._spot_1d_latest_open_ts()
        key = (tf_ver, limit)
        cached = self._rev_cache.get(key)
        if cached is not None:
            return cached
        with self._rev_lock:
            cached = self._rev_cache.get(key)
            if cached is not None:
                return cached
            try:
                tot_row = self.market_pool.fetchone(
                    "SELECT COUNT(*) AS cnt FROM spot_instruments WHERE is_active = 1;"
                )
                total_syms = int(tot_row["cnt"]) if tot_row is not None else 0
                spot_rows = self.market_pool.fetchall(
                    """
                    SELECT s.symbol, s.futures_symbol
                    FROM spot_instruments s
                    LEFT JOIN instruments i ON i.symbol = s.futures_symbol
                    WHERE s.is_active = 1
                    ORDER BY COALESCE(i.volume_24h_usdt, 0.0) DESC
                    LIMIT ?;
                    """,
                    (limit,),
                )
            except Exception:
                total_syms = 0
                spot_rows = []
            items: list[ReversalScannerItemDto] = []
            scanned = 0
            for row in spot_rows:
                spot_sym = str(row["symbol"])
                fut_sym = str(row["futures_symbol"]) if row["futures_symbol"] is not None else None
                snap = load_spot_market_snapshot(
                    self.market_pool, spot_sym, limit=CANONICAL_CALC_WINDOW
                )
                if snap is None or snap.n_bars < 180:
                    continue
                scanned += 1
                ohlcv = OHLCVArrays.from_snapshot(snap, include_oi=False)
                res = compute_reversal_zones(ohlcv)
                cap = float(res.capitulation_index[-1])
                touch = bool(res.touch_signal[-1])
                accum = bool(res.accumulation_bar[-1])
                interesting = res.regime in ("NEAR_FLOOR", "BELOW_FLOOR", "RECLAIM")
                if cap >= 45.0 or touch or accum or interesting:
                    items.append(
                        ReversalScannerItemDto(
                            symbol=spot_sym,
                            futures_symbol=fut_sym,
                            close=float(ohlcv.close[-1]),
                            macro_floor=float(res.macro_floor[-1]),
                            drawdown_pct=round(float(res.drawdown_pct[-1]), 2),
                            distance_atr=round(float(res.distance_atr[-1]), 2),
                            capitulation=round(cap, 2),
                            touch=touch,
                            accumulation=accum,
                            regime=res.regime,
                            status=res.status,
                        )
                    )
            items.sort(key=lambda x: (x.accumulation, x.touch, x.capitulation), reverse=True)
            resp = ReversalScannerResponse(
                market="spot",
                scanned_symbols=scanned,
                total_symbols=total_syms,
                closed_bar_ts=tf_ver,
                computed_at_ms=int(time.time() * 1000),
                items=items[:150],
            )
            if len(self._rev_cache) > 8:
                self._rev_cache.clear()
            self._rev_cache[key] = resp
            return resp

    def load_trades_summary(self) -> TradesSummaryResponse:
        ex_tel = self.load_executor_telemetry()
        if self.execution_pool is None:
            return TradesSummaryResponse(
                execution_available=False, executor_status="OFFLINE", executor_mode="UNKNOWN",
                total_trades=0, winrate_pct=0.0, profit_factor=None,
                max_drawdown_usdt=0.0, net_pnl_usdt=0.0, trades=[],
            )
        # Compute aggregates over ALL closed trades (not just the 100-row table page!)
        all_rows = self.execution_pool.fetchall(
            "SELECT net_pnl FROM trades_pnl ORDER BY closed_at_ms ASC;"
        )
        total = len(all_rows)
        wins = 0
        gross_win = 0.0
        gross_loss = 0.0
        equity = 0.0
        peak = 0.0
        max_dd = 0.0
        for r in all_rows:
            pnl = float(r["net_pnl"])
            if pnl > 0.0:
                wins += 1
                gross_win += pnl
            elif pnl < 0.0:
                gross_loss += abs(pnl)
            equity += pnl
            if equity > peak:
                peak = equity
            if peak - equity > max_dd:
                max_dd = peak - equity

        pf: float | None = round(gross_win / gross_loss, 2) if gross_loss > 0.0 else None

        page_rows = self.execution_pool.fetchall(
            """
            SELECT trade_id, symbol, side, entry_price, exit_price, amount, net_pnl, closed_at_ms
            FROM trades_pnl
            ORDER BY closed_at_ms DESC
            LIMIT 100;
            """
        )
        trades = [
            TradeRowDto(
                trade_id=str(r["trade_id"]), symbol=str(r["symbol"]), side=str(r["side"]),
                entry_price=float(r["entry_price"]), exit_price=float(r["exit_price"]),
                amount=float(r["amount"]), net_pnl=float(r["net_pnl"]),
                closed_at_ms=int(r["closed_at_ms"]),
            )
            for r in page_rows
        ]
        return TradesSummaryResponse(
            execution_available=True, executor_status=ex_tel.status, executor_mode=ex_tel.mode,
            last_reconcile_ms=ex_tel.last_reconcile_ms, heartbeat_updated_ms=ex_tel.updated_at_ms,
            total_trades=total, winrate_pct=round((wins / total) * 100.0, 2) if total > 0 else 0.0,
            profit_factor=pf, max_drawdown_usdt=round(max_dd, 2),
            net_pnl_usdt=round(equity, 2), trades=trades,
        )
