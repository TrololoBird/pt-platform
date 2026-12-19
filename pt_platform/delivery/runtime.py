"""Read-only database runtime & indicator evaluator for pt-delivery."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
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


def _scan_divergences_worker(
    market_db_path: str, tf: str, vst_only: bool
) -> tuple[int, int, int, int, list[dict[str, Any]]]:
    """Run full-market divergence scan in a separate process (zero GIL impact on /api/health)."""
    tf_lit: Timeframe = tf if tf in TF_MS else "1h"  # type: ignore[assignment]
    tf_ms = TF_MS[tf_lit]
    with ReadOnlyPool(Path(market_db_path), pool_size=1) as pool:
        where_extra = " AND tradable_on_bingx_vst = 1" if vst_only else ""
        inst_rows = pool.fetchall(
            f"SELECT symbol FROM instruments WHERE is_active = 1{where_extra} "
            "ORDER BY tradable_on_bingx_vst DESC, volume_24h_usdt DESC;"
        )
        total_syms = len(inst_rows)
        items: list[dict[str, Any]] = []
        scanned = 0
        max_open = 0
        for row in inst_rows:
            sym = str(row["symbol"])
            snap = load_market_snapshot(
                pool, sym, tf_lit, limit=CANONICAL_CALC_WINDOW,
                include_oi=True, include_force_orders=False,
            )
            if snap is None or snap.n_bars < 40:
                continue
            scanned += 1
            b_open = int(snap.open_ts[-1])
            if b_open > max_open:
                max_open = b_open
            ohlcv = OHLCVArrays.from_snapshot(snap, include_oi=True)
            res = compute_divergences(ohlcv)
            min_confirm = max(0, len(ohlcv) - 35)
            for sig in res.signals:
                if sig.confirmed_idx < min_confirm:
                    continue
                items.append(
                    {
                        "symbol": sym,
                        "tf": tf,
                        "kind": sig.kind,
                        "metric": sig.metric,
                        "pivot1_time": sig.pivot1_ts // 1000,
                        "pivot2_time": sig.pivot2_ts // 1000,
                        "confirmed_time": sig.confirmed_ts // 1000,
                        "price1": sig.price1,
                        "price2": sig.price2,
                        "osc1": round(sig.osc1, 4),
                        "osc2": round(sig.osc2, 4),
                        "strength": sig.strength,
                    }
                )
        items.sort(key=lambda d: (int(d["confirmed_time"]), float(d["strength"])), reverse=True)
        bar_close = max_open + tf_ms - 1 if max_open > 0 else 0
        return scanned, total_syms, max_open, bar_close, items


def _scan_peak_dump_worker(
    market_db_path: str, tf: str, vst_only: bool
) -> tuple[int, int, int, int, list[dict[str, Any]]]:
    """Run full-market Peak & Dump scan in a separate process (zero GIL impact on /api/health)."""
    tf_lit: Timeframe = tf if tf in TF_MS else "15m"  # type: ignore[assignment]
    tf_ms = TF_MS[tf_lit]
    with ReadOnlyPool(Path(market_db_path), pool_size=1) as pool:
        where_extra = " AND tradable_on_bingx_vst = 1" if vst_only else ""
        inst_rows = pool.fetchall(
            f"SELECT symbol FROM instruments WHERE is_active = 1{where_extra} "
            "ORDER BY tradable_on_bingx_vst DESC, volume_24h_usdt DESC;"
        )
        total_syms = len(inst_rows)
        items: list[dict[str, Any]] = []
        scanned = 0
        max_open = 0
        for row in inst_rows:
            sym = str(row["symbol"])
            snap = load_market_snapshot(
                pool, sym, tf_lit, limit=CANONICAL_CALC_WINDOW,
                include_oi=True, include_force_orders=False,
            )
            if snap is None or snap.n_bars < 40:
                continue
            scanned += 1
            b_open = int(snap.open_ts[-1])
            if b_open > max_open:
                max_open = b_open
            ohlcv = OHLCVArrays.from_snapshot(snap, include_oi=True)
            res = compute_peak_dump(ohlcv)
            min_idx = max(0, len(ohlcv) - 12)
            for ev in reversed(res.events):
                if ev.bar_idx < min_idx:
                    break
                items.append(
                    {
                        "symbol": sym,
                        "tf": tf,
                        "side": ev.side,
                        "grade": ev.grade,
                        "time": ev.open_ts // 1000,
                        "price": ev.price,
                        "z_dev": ev.z_dev,
                        "rsi7": ev.rsi7,
                        "v_spike": ev.v_spike,
                        "status": res.status,
                    }
                )
                break
        items.sort(key=lambda x: (int(x["time"]), abs(float(x["z_dev"]))), reverse=True)
        bar_close = max_open + tf_ms - 1 if max_open > 0 else 0
        return scanned, total_syms, max_open, bar_close, items


def _scan_reversal_worker(
    market_db_path: str,
) -> tuple[int, int, int, int, list[dict[str, Any]]]:
    """Run full Spot 1D reversal scan in a separate process (zero GIL impact on /api/health)."""
    with ReadOnlyPool(Path(market_db_path), pool_size=1) as pool:
        try:
            spot_rows = pool.fetchall(
                """
                SELECT s.symbol, s.futures_symbol
                FROM spot_instruments s
                LEFT JOIN instruments i ON i.symbol = s.futures_symbol
                WHERE s.is_active = 1
                ORDER BY COALESCE(i.volume_24h_usdt, 0.0) DESC;
                """
            )
        except Exception:
            return 0, 0, 0, 0, []
        total_syms = len(spot_rows)
        items: list[dict[str, Any]] = []
        scanned = 0
        max_open = 0
        for row in spot_rows:
            spot_sym = str(row["symbol"])
            fut_sym = str(row["futures_symbol"]) if row["futures_symbol"] is not None else None
            snap = load_spot_market_snapshot(pool, spot_sym, limit=CANONICAL_CALC_WINDOW)
            if snap is None or snap.n_bars < 180:
                continue
            scanned += 1
            b_open = int(snap.open_ts[-1])
            if b_open > max_open:
                max_open = b_open
            ohlcv = OHLCVArrays.from_snapshot(snap, include_oi=False)
            res = compute_reversal_zones(ohlcv)
            cap = float(res.capitulation_index[-1])
            touch = bool(res.touch_signal[-1])
            accum = bool(res.accumulation_bar[-1])
            interesting = res.regime in ("NEAR_FLOOR", "BELOW_FLOOR", "RECLAIM")
            if cap >= 45.0 or touch or accum or interesting:
                items.append(
                    {
                        "symbol": spot_sym,
                        "futures_symbol": fut_sym,
                        "close": float(ohlcv.close[-1]),
                        "macro_floor": float(res.macro_floor[-1]),
                        "drawdown_pct": round(float(res.drawdown_pct[-1]), 2),
                        "distance_atr": round(float(res.distance_atr[-1]), 2),
                        "capitulation": round(cap, 2),
                        "touch": touch,
                        "accumulation": accum,
                        "regime": res.regime,
                        "status": res.status,
                    }
                )
        items.sort(
            key=lambda x: (
                bool(x["accumulation"]),
                bool(x["touch"]),
                x["regime"] in ("RECLAIM", "BELOW_FLOOR", "NEAR_FLOOR"),
                float(x["capitulation"]),
            ),
            reverse=True,
        )
        bar_close = max_open + TF_MS["1d"] - 1 if max_open > 0 else 0
        return scanned, total_syms, max_open, bar_close, items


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
        self._scan_pool: ProcessPoolExecutor | None = None
        self.tg_worker_status: dict[str, Any] = {
            "enabled": False,
            "state": "idle",
            "last_loop_ms": 0,
            "last_error": "",
            "oms_events_error": "",
        }
        # Scanner caches keyed by (tf_batch_gen_or_open_ts, tf, vst_only)
        self._div_cache: dict[tuple[int, str, bool], DivergencesScannerResponse] = {}
        self._pd_cache: dict[tuple[int, str, bool], PeakDumpScannerResponse] = {}
        self._rev_cache: dict[int, ReversalScannerResponse] = {}
        self._ind_cache: dict[tuple[str, str, str, int, int], IndicatorBundle] = {}
        self._inst_cache: dict[tuple[str, bool, bool, int], tuple[float, list[InstrumentItem]]] = {}
        self._counts_cache: tuple[float, int, int] = (0.0, 0, 0)
        self._div_lock = threading.Lock()
        self._pd_lock = threading.Lock()
        self._rev_lock = threading.Lock()
        self._ind_lock = threading.Lock()
        self._exec_lock = threading.Lock()
        self._scan_pool_lock = threading.Lock()

    def _get_scan_pool(self) -> ProcessPoolExecutor:
        if self._scan_pool is None:
            with self._scan_pool_lock:
                if self._scan_pool is None:
                    self._scan_pool = ProcessPoolExecutor(max_workers=1)
        return self._scan_pool

    def ensure_execution_pool(self) -> None:
        """Lazily open execution.db RO pool if the file appeared after startup."""
        if self.execution_pool is not None:
            return
        with self._exec_lock:
            if self.execution_pool is None and self.cfg.dbs.execution_db.is_file():
                self.execution_pool = ReadOnlyPool(self.cfg.dbs.execution_db, pool_size=2)

    def close(self) -> None:
        if self._scan_pool is not None:
            self._scan_pool.shutdown(wait=False, cancel_futures=True)
            self._scan_pool = None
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

    def load_telegram_health(self) -> dict[str, Any]:
        """Return Telegram worker state, alert cursor lag, and oms_events error."""
        info = dict(self.tg_worker_status)
        try:
            cur_row = self.delivery_writer.fetchone(
                "SELECT value FROM tg_state WHERE key = 'last_alert_seq_id';"
            )
            cursor_seq = int(cur_row["value"]) if cur_row is not None else 0
            mx_row = self.health_pool.fetchone("SELECT COALESCE(MAX(seq_id), 0) AS mx FROM alerts;")
            max_seq = int(mx_row["mx"]) if mx_row is not None else 0
            info["alert_cursor_seq"] = cursor_seq
            info["alert_max_seq"] = max_seq
            info["alert_cursor_lag"] = max(max_seq - cursor_seq, 0)
        except Exception as exc:
            info["cursor_error"] = str(exc)
        return info

    def get_plan_execution_status(self, plan_id: str) -> str | None:
        """Look up consumed status of *plan_id* in execution.db (RO)."""
        statuses = self.get_plans_execution_statuses([plan_id])
        return statuses.get(plan_id)

    def get_plans_execution_statuses(self, plan_ids: Sequence[str]) -> dict[str, str]:
        """Batch-fetch execution statuses for a page of plan_ids in ONE SQL query."""
        if not plan_ids:
            return {}
        self.ensure_execution_pool()
        if self.execution_pool is None:
            return {}
        try:
            placeholders = ",".join("?" for _ in plan_ids)
            rows = self.execution_pool.fetchall(
                f"SELECT plan_id, status FROM consumed_plans WHERE plan_id IN ({placeholders});",
                tuple(plan_ids),
            )
            return {str(r["plan_id"]): str(r["status"]) for r in rows}
        except Exception:
            return {pid: "UNAVAILABLE" for pid in plan_ids}

    def _tf_cache_key_gen(self, tf: str) -> int:
        """Return collector tf_batch_gen for *tf* if available, else MAX(open_ts)."""
        try:
            tel = self.load_collector_telemetry()
            st = tel.tf_batch_state.get(tf)
            if st and st.get("tf_batch_gen", 0) > 0:
                return int(st["tf_batch_gen"])
        except Exception:
            pass
        return self._tf_latest_open_ts(tf)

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
            return ExecutorTelemetryDto(
                status="OFFLINE", mode="UNKNOWN", schema_version=0, block_reason="NO_EXECUTION_DB"
            )
        schema_ver = 0
        try:
            uv_row = self.execution_pool.fetchone("PRAGMA user_version;")
            if uv_row is not None:
                schema_ver = int(uv_row[0])
        except Exception:
            schema_ver = 0
        if schema_ver < 3:
            return ExecutorTelemetryDto(
                status="OFFLINE",
                mode="UNKNOWN",
                schema_version=schema_ver,
                entry_allowed=False,
                block_reason=f"SCHEMA_V{schema_ver}",
            )
        try:
            row = self.execution_pool.fetchone("SELECT * FROM executor_heartbeat WHERE id = 1;")
        except Exception as exc:
            return ExecutorTelemetryDto(
                status="OFFLINE",
                mode="UNKNOWN",
                schema_version=schema_ver,
                entry_allowed=False,
                block_reason="HEARTBEAT_UNAVAILABLE",
                last_error=str(exc),
            )
        if row is None:
            return ExecutorTelemetryDto(
                status="OFFLINE",
                mode="UNKNOWN",
                schema_version=schema_ver,
                entry_allowed=False,
                block_reason="EXECUTOR_OFFLINE",
            )
        keys = set(row.keys())
        updated_ms = int(row["updated_at_ms"])
        now_ms = int(time.time() * 1000)
        is_online = (now_ms - updated_ms) <= 30_000
        reconciled = bool(row["reconciled"])
        auth_locked = bool(row["auth_locked"]) if "auth_locked" in keys else False
        bal_updated_ms = int(row["balance_updated_ms"]) if "balance_updated_ms" in keys else 0
        bal_age_ms = max(now_ms - bal_updated_ms, 0) if bal_updated_ms > 0 else 0
        pos_synced = bool(row["position_mode_synced"])
        entry_allowed = (
            bool(row["entry_allowed"])
            if "entry_allowed" in keys
            else (is_online and reconciled and not auth_locked and pos_synced)
        )
        block_reason = str(row["block_reason"] or "") if "block_reason" in keys else ""
        if not is_online:
            entry_allowed = False
            block_reason = block_reason or "HEARTBEAT_STALE"
        return ExecutorTelemetryDto(
            status="ONLINE" if is_online else "STALE",
            mode=str(row["mode"] or "UNKNOWN"),
            schema_version=schema_ver,
            entry_allowed=entry_allowed,
            block_reason=block_reason,
            auth_locked=auth_locked,
            reconciled=reconciled,
            last_reconcile_ms=int(row["last_reconcile_ms"]),
            ws_orders_ok=bool(row["ws_orders_ok"]),
            ws_positions_ok=bool(row["ws_positions_ok"]),
            position_mode_synced=pos_synced,
            free_balance_usdt=float(row["free_balance_usdt"]),
            balance_age_ms=bal_age_ms,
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
            pd_res = compute_peak_dump(ohlcv)
            rev = compute_reversal_zones(ohlcv) if market == "spot" else None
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

    async def scan_divergences_async(
        self, tf: str, limit: int, *, vst_only: bool = False
    ) -> DivergencesScannerResponse:
        tf_gen = await asyncio.to_thread(self._tf_cache_key_gen, tf)
        key = (tf_gen, tf, vst_only)
        cached = self._div_cache.get(key)
        if cached is not None:
            return cached.model_copy(update={"items": cached.items[:limit]})
        loop = asyncio.get_running_loop()
        scanned, total_syms, bar_open, bar_close, raw_items = await loop.run_in_executor(
            self._get_scan_pool(),
            _scan_divergences_worker,
            str(self.cfg.dbs.market_db),
            tf,
            vst_only,
        )
        dtos = [DivergenceDto(**it) for it in raw_items]
        resp = DivergencesScannerResponse(
            tf=tf,
            market="futures",
            scanned_symbols=scanned,
            total_symbols=total_syms,
            closed_bar_ts=bar_open,
            bar_open_ms=bar_open,
            bar_close_ms=bar_close,
            computed_at_ms=int(time.time() * 1000),
            items=dtos,
        )
        with self._div_lock:
            if len(self._div_cache) > 16:
                self._div_cache.clear()
            self._div_cache[key] = resp
        return resp.model_copy(update={"items": resp.items[:limit]})

    async def scan_peak_dump_async(
        self, tf: str, limit: int, *, vst_only: bool = False
    ) -> PeakDumpScannerResponse:
        tf_gen = await asyncio.to_thread(self._tf_cache_key_gen, tf)
        key = (tf_gen, tf, vst_only)
        cached = self._pd_cache.get(key)
        if cached is not None:
            return cached.model_copy(update={"items": cached.items[:limit]})
        loop = asyncio.get_running_loop()
        scanned, total_syms, bar_open, bar_close, raw_items = await loop.run_in_executor(
            self._get_scan_pool(),
            _scan_peak_dump_worker,
            str(self.cfg.dbs.market_db),
            tf,
            vst_only,
        )
        dtos = [PeakDumpScannerItemDto(**it) for it in raw_items]
        resp = PeakDumpScannerResponse(
            tf=tf,
            market="futures",
            scanned_symbols=scanned,
            total_symbols=total_syms,
            closed_bar_ts=bar_open,
            bar_open_ms=bar_open,
            bar_close_ms=bar_close,
            computed_at_ms=int(time.time() * 1000),
            items=dtos,
        )
        with self._pd_lock:
            if len(self._pd_cache) > 16:
                self._pd_cache.clear()
            self._pd_cache[key] = resp
        return resp.model_copy(update={"items": resp.items[:limit]})

    async def scan_reversal_zones_async(self, limit: int) -> ReversalScannerResponse:
        tf_ver = await asyncio.to_thread(self._spot_1d_latest_open_ts)
        cached = self._rev_cache.get(tf_ver)
        if cached is not None:
            return cached.model_copy(update={"items": cached.items[:limit]})
        loop = asyncio.get_running_loop()
        scanned, total_syms, bar_open, bar_close, raw_items = await loop.run_in_executor(
            self._get_scan_pool(),
            _scan_reversal_worker,
            str(self.cfg.dbs.market_db),
        )
        dtos = [ReversalScannerItemDto(**it) for it in raw_items]
        resp = ReversalScannerResponse(
            market="spot",
            scanned_symbols=scanned,
            total_symbols=total_syms,
            closed_bar_ts=bar_open,
            bar_open_ms=bar_open,
            bar_close_ms=bar_close,
            computed_at_ms=int(time.time() * 1000),
            items=dtos,
        )
        with self._rev_lock:
            if len(self._rev_cache) > 8:
                self._rev_cache.clear()
            self._rev_cache[tf_ver] = resp
        return resp.model_copy(update={"items": resp.items[:limit]})

    def scan_divergences(self, tf: str, limit: int) -> DivergencesScannerResponse:
        """Synchronous wrapper for tests/direct callers."""
        scanned, total_syms, bar_open, bar_close, raw_items = _scan_divergences_worker(
            str(self.cfg.dbs.market_db), tf, False
        )
        return DivergencesScannerResponse(
            tf=tf,
            market="futures",
            scanned_symbols=scanned,
            total_symbols=total_syms,
            closed_bar_ts=bar_open,
            bar_open_ms=bar_open,
            bar_close_ms=bar_close,
            computed_at_ms=int(time.time() * 1000),
            items=[DivergenceDto(**it) for it in raw_items[:limit]],
        )

    def scan_peak_dump(self, tf: str, limit: int) -> PeakDumpScannerResponse:
        """Synchronous wrapper for tests/direct callers."""
        scanned, total_syms, bar_open, bar_close, raw_items = _scan_peak_dump_worker(
            str(self.cfg.dbs.market_db), tf, False
        )
        return PeakDumpScannerResponse(
            tf=tf,
            market="futures",
            scanned_symbols=scanned,
            total_symbols=total_syms,
            closed_bar_ts=bar_open,
            bar_open_ms=bar_open,
            bar_close_ms=bar_close,
            computed_at_ms=int(time.time() * 1000),
            items=[PeakDumpScannerItemDto(**it) for it in raw_items[:limit]],
        )

    def scan_reversal_zones(self, limit: int) -> ReversalScannerResponse:
        """Synchronous wrapper for tests/direct callers."""
        scanned, total_syms, bar_open, bar_close, raw_items = _scan_reversal_worker(
            str(self.cfg.dbs.market_db)
        )
        return ReversalScannerResponse(
            market="spot",
            scanned_symbols=scanned,
            total_symbols=total_syms,
            closed_bar_ts=bar_open,
            bar_open_ms=bar_open,
            bar_close_ms=bar_close,
            computed_at_ms=int(time.time() * 1000),
            items=[ReversalScannerItemDto(**it) for it in raw_items[:limit]],
        )

    def load_trades_summary(self) -> TradesSummaryResponse:
        ex_tel = self.load_executor_telemetry()
        if self.execution_pool is None:
            return TradesSummaryResponse(
                execution_available=False, schema_version=0,
                executor_status="OFFLINE", executor_mode="UNKNOWN",
                total_trades=0, winrate_pct=0.0, profit_factor=None,
                max_drawdown_usdt=0.0, net_pnl_usdt=0.0, trades=[],
            )
        has_mode_col = ex_tel.schema_version >= 3 and ex_tel.mode in ("VST", "LIVE")
        if has_mode_col:
            all_rows = self.execution_pool.fetchall(
                "SELECT net_pnl FROM trades_pnl WHERE mode = ? ORDER BY closed_at_ms ASC;",
                (ex_tel.mode,),
            )
        else:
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

        if has_mode_col:
            page_rows = self.execution_pool.fetchall(
                """
                SELECT trade_id, symbol, side, entry_price, exit_price, amount,
                       net_pnl, closed_at_ms
                FROM trades_pnl
                WHERE mode = ?
                ORDER BY closed_at_ms DESC
                LIMIT 100;
                """,
                (ex_tel.mode,),
            )
        else:
            page_rows = self.execution_pool.fetchall(
                """
                SELECT trade_id, symbol, side, entry_price, exit_price, amount,
                       net_pnl, closed_at_ms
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
            execution_available=True, schema_version=ex_tel.schema_version,
            executor_status=ex_tel.status, executor_mode=ex_tel.mode,
            last_reconcile_ms=ex_tel.last_reconcile_ms, heartbeat_updated_ms=ex_tel.updated_at_ms,
            total_trades=total, winrate_pct=round((wins / total) * 100.0, 2) if total > 0 else 0.0,
            profit_factor=pf, max_drawdown_usdt=round(max_dd, 2),
            net_pnl_usdt=round(equity, 2), trades=trades,
        )
