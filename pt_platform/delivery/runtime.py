"""Read-only database runtime & indicator evaluator for pt-delivery."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import re
import sqlite3
import threading
import time
from collections import OrderedDict
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Any, cast

import aiohttp
from fastapi import HTTPException

from pt_platform.config import PlatformConfig, capture_build_info
from pt_platform.core.json_codec import JSONDecodeError, dumps_str, loads
from pt_platform.core.types import COLLECTOR_TFS, TF_MS, MarketKind, Timeframe, is_timeframe
from pt_platform.delivery.market_context import load_market_context
from pt_platform.delivery.schemas import (
    BuildInfoDto,
    CollectorTelemetryDto,
    ExecutorTelemetryDto,
    ExternalFeedDto,
    FormingBarDto,
    InstrumentItem,
    SpotPlansResponse,
    SpotPoolPlanDto,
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
    load_frvp_source_bars,
    load_market_snapshot,
    load_spot_market_snapshot,
)
from pt_platform.storage.schemas import DELIVERY_SCHEMA_SQL, migrate_delivery_schema
from pt_platform.storage.structural_zones import load_active_structural_zones
from pt_platform.strategies.spot_planner import build_spot_pool_plans

LOGGER = logging.getLogger(__name__)
_EXCHANGE_ID_RE = re.compile(r"^[A-Za-z0-9_.:/-]{1,40}$")


def _sanitize_log_text(value: object) -> str:
    """Strip CR/LF and control characters before logging untrusted values."""
    cleaned = str(value).replace("\r", "").replace("\n", "")
    return "".join(ch if ch >= " " and ch != "\x7f" else " " for ch in cleaned)


def parse_forming_bar(
    row: list[Any], interval: int, now: int, *, provisional: bool = False
) -> FormingBarDto | None:
    """Only the current, UTC-aligned Binance interval can be displayed as forming."""
    opened, closed = int(row[0]), int(row[6])
    if opened != now // interval * interval or closed != opened + interval - 1:
        return None
    o, h, low, c, vol = map(float, row[1:6])
    if not all(math.isfinite(v) for v in (o, h, low, c, vol)):
        return None
    if not (0 < low <= min(o, c) <= max(o, c) <= h and vol >= 0):
        return None
    return FormingBarDto(
        time=opened // 1000, open_ts_ms=opened, close_ts_ms=closed,
        open=o, high=h, low=low, close=c, volume=vol, provisional=provisional,
    )


def _load_json_dict(raw: str, field: str) -> dict[str, Any]:
    try:
        value = loads(raw)
        if isinstance(value, dict):
            return value
        raise ValueError("expected an object")
    except (ValueError, TypeError) as exc:
        LOGGER.warning("Invalid %s: %s", field, exc)
        return {}


def _integer_metrics(data: dict[str, Any], field: str) -> dict[str, int]:
    result = {}
    for key, value in data.items():
        try:
            result[key] = int(value)
        except (ValueError, TypeError, OverflowError) as exc:
            LOGGER.warning("Invalid %s.%s: %s", field, key, exc)
    return result


def update_forming_bar(
    bar: FormingBarDto | None, price: float | None, tick_ms: int | None, now: int,
) -> FormingBarDto | None:
    if bar is None or not bar.open_ts_ms <= now <= bar.close_ts_ms:
        return None
    if (tick_ms is None or not bar.open_ts_ms <= tick_ms <= min(now + 1_000, bar.close_ts_ms)
            or price is None
            or not math.isfinite(price) or price <= 0):
        return bar
    return bar.model_copy(update={
        "close": price, "high": max(bar.high, price), "low": min(bar.low, price),
    })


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
        self.build_info = capture_build_info(config.base_dir)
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
        self.tg_worker_status: dict[str, Any] = {
            "enabled": False,
            "state": "idle",
            "last_loop_ms": 0,
            "last_error": "",
            "oms_events_error": "",
        }
        self._ind_cache: OrderedDict[
            tuple[
                str,
                str,
                str,
                int,
                int,
                int,
                bool,
                int,
                int,
                tuple[int, int, float, str],
                bytes,
            ],
            IndicatorBundle,
        ] = OrderedDict()
        self._inst_cache: dict[tuple[str, bool, int], tuple[float, list[InstrumentItem]]] = {}
        self._counts_cache: tuple[float, int, int] = (0.0, 0, 0)
        self._ind_lock = threading.Lock()
        self._exec_lock = threading.Lock()
        self._session: aiohttp.ClientSession | None = None
        self._bar_locks: dict[tuple[str, str, str], asyncio.Lock] = {}
        self._forming: dict[
            tuple[str, str, str], tuple[float, int, FormingBarDto | None]
        ] = {}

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
        sym_row = self.health_pool.fetchone(
            "SELECT COUNT(*) AS cnt FROM instruments WHERE is_active = 1;"
        )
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
                FROM tg_outbox
                WHERE status IN ('PENDING', 'FAILED');
                """
            )
            if row is None:
                return 0, 0
            return int(row["p_cnt"] or 0), int(row["f_cnt"] or 0)
        except sqlite3.Error as exc:
            LOGGER.warning("Cannot read outbox counts: %s", exc)
            return 0, 0

    def load_telegram_health(self) -> dict[str, Any]:
        """Return Telegram worker state, alert cursor lag, and oms_events error."""
        info = dict(self.tg_worker_status)
        try:
            cur_row = self.delivery_writer.fetchone(
                "SELECT value, updated_at_ms FROM tg_state WHERE key = 'last_alert_seq_id';"
            )
            now = int(time.time() * 1000)
            for lane in ("", "p0_"):
                last = info.get(lane + "last_loop_ms")
                info[lane + "worker_age_ms"] = max(now - last, 0) if last else None
            info["alert_cursor_age_ms"] = (
                max(now - cur_row["updated_at_ms"], 0) if cur_row else None
            )
            expired = self.delivery_writer.fetchone(
                "SELECT count(*) FROM tg_outbox WHERE status='PENDING' "
                "AND expires_at_ms>0 AND expires_at_ms<=?", (now,)
            )
            info["expired_pending"] = expired[0] if expired else 0
            cursor_seq = int(cur_row["value"]) if cur_row is not None else 0
            mx_row = self.health_pool.fetchone("SELECT COALESCE(MAX(seq_id), 0) AS mx FROM alerts;")
            max_seq = int(mx_row["mx"]) if mx_row is not None else 0
            info["alert_cursor_seq"] = cursor_seq
            info["alert_max_seq"] = max_seq
            info["alert_cursor_lag"] = max(max_seq - cursor_seq, 0)
            info["alert_cursor_ahead"] = max(cursor_seq - max_seq, 0)
        except (sqlite3.Error, ValueError, TypeError) as exc:
            info["cursor_error"] = str(exc)
        return info

    def get_plan_execution_status(self, plan_id: str) -> tuple[str, float] | None:
        return self.get_plans_execution_statuses([plan_id]).get(plan_id)

    def get_plans_execution_statuses(
        self, plan_ids: Sequence[str],
    ) -> dict[str, tuple[str, float]]:
        """Batch entry states and partial volumes, scoped to the heartbeat owner."""
        if not plan_ids:
            return {}
        self.ensure_execution_pool()
        if self.execution_pool is None:
            return {pid: ("UNAVAILABLE", 0.0) for pid in plan_ids}
        try:
            version = self.execution_pool.fetchone("PRAGMA user_version")
            if version and int(version[0]) >= 3:
                query = """
                    SELECT c.plan_id, COALESCE(o.status,c.status) AS status,
                           COALESCE(o.filled,0) AS filled
                    FROM executor_heartbeat h JOIN consumed_plans c
                      ON c.account_id=h.account_id AND c.mode=h.mode
                    LEFT JOIN orders o ON o.plan_id=c.plan_id AND o.account_id=c.account_id
                      AND o.mode=c.mode AND o.owner='BOT' AND o.role='ENTRY'
                    WHERE h.id=1 AND c.plan_id IN (SELECT value FROM json_each(?))
                    ORDER BY o.updated_at_ms ASC
                """
            else:
                query = ("SELECT plan_id, status, 0 AS filled FROM consumed_plans "
                         "WHERE plan_id IN (SELECT value FROM json_each(?))")
            rows = self.execution_pool.fetchall(query, (dumps_str(list(plan_ids)),))
            return {str(r["plan_id"]): (str(r["status"]), float(r["filled"])) for r in rows}
        except sqlite3.Error as exc:
            LOGGER.warning("Cannot read plan execution statuses: %s", exc)
            return {pid: ("UNAVAILABLE", 0.0) for pid in plan_ids}

    def load_wal_sizes(self) -> dict[str, int]:
        """Return current `-wal` byte sizes across market, execution, and delivery SQLite files."""
        targets = (
            ("market", self.cfg.dbs.market_db),
            ("execution", self.cfg.dbs.execution_db),
            ("delivery", self.cfg.dbs.delivery_db),
        )
        sizes: dict[str, int] = {}
        for name, db_path in targets:
            wal_path = db_path.with_name(f"{db_path.name}-wal")
            try:
                sizes[name] = wal_path.stat().st_size if wal_path.is_file() else 0
            except OSError as exc:
                LOGGER.warning("Cannot stat WAL file %s: %s", wal_path, exc)
                sizes[name] = 0
        return sizes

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
        except sqlite3.Error as exc:
            LOGGER.warning("Cannot read collector telemetry: %s", exc)
            return CollectorTelemetryDto()
        if row is None:
            return CollectorTelemetryDto()
        keys = set(row.keys())
        def read(field: str) -> dict[str, Any]:
            return _load_json_dict(row[field], field) if field in keys else {}

        errs = _integer_metrics(read("runtime_errors_json"), "runtime_errors_json")
        tf_closes = _integer_metrics(read("tf_last_close_json"), "tf_last_close_json")
        tf_batch = {
            k: _integer_metrics(v, "tf_batch_state_json")
            for k, v in read("tf_batch_state_json").items() if isinstance(v, dict)
        }
        ob_status = read("orderbook_status_json")
        build_raw = read("build_info_json")
        build_started = build_raw.get("started_at_ms", 0)
        raw_dirty = build_raw.get("git_dirty", False)
        git_dirty_val: bool | str = (
            raw_dirty if isinstance(raw_dirty, bool) or raw_dirty == "UNKNOWN" else bool(raw_dirty)
        )
        collector_build = BuildInfoDto(
            git_sha=str(build_raw.get("git_sha", "")),
            git_dirty=git_dirty_val,
            started_at_ms=(
                int(build_started)
                if isinstance(build_started, int) and not isinstance(build_started, bool)
                else 0
            ),
        )
        raw_deg_reasons = (
            row["degraded_reasons_json"] if "degraded_reasons_json" in keys else "[]"
        )
        try:
            parsed_deg = loads(str(raw_deg_reasons or "[]"))
            deg_reasons = [str(x) for x in parsed_deg] if isinstance(parsed_deg, list) else []
        except (JSONDecodeError, ValueError, TypeError):
            deg_reasons = []
        metrics = _integer_metrics(read("close_metrics_json"), "close_metrics_json")
        ages = read("channel_ages_json")
        skew = ages.get("clock_skew_ms")
        return CollectorTelemetryDto(
            clock_skew_ms=skew if isinstance(skew, int) and not isinstance(skew, bool) else None,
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
            degraded_reasons=deg_reasons,
            worker_errors=int(row["worker_errors"]) if "worker_errors" in keys else 0,
            dead_letter_count=int(row["dead_letter_count"]) if "dead_letter_count" in keys else 0,
            pending_evaluations=(
                int(row["pending_evaluations"]) if "pending_evaluations" in keys else 0
            ),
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
            eval_queue_depth=int(metrics.get("eval_queue_depth", 0)),
            eval_queue_max=int(metrics.get("eval_queue_max", 0)),
            last_close_arrival_ms=int(metrics.get("last_close_arrival_ms", 0)),
            last_close_write_ms=int(metrics.get("last_close_write_ms", 0)),
            sqlite_write_ms=int(metrics.get("sqlite_write_ms", 0)),
            last_close_sqlite_write_ms=int(
                metrics.get("last_close_sqlite_write_ms", metrics.get("sqlite_write_ms", 0))
            ),
            last_close_eval_p50_ms=int(metrics.get("last_close_eval_p50_ms", 0)),
            last_close_eval_p95_ms=int(metrics.get("last_close_eval_p95_ms", 0)),
            last_close_eval_max_ms=int(metrics.get("last_close_eval_max_ms", 0)),
            last_close_ts_ms=int(metrics.get("last_close_ts_ms", 0)),
            last_close_eval_count=int(metrics.get("last_close_eval_count", 0)),
            orderbook_status=ob_status,
            build_info=collector_build,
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
        except sqlite3.Error as exc:
            LOGGER.warning("Cannot read execution schema: %s", exc)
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
        except (sqlite3.Error, ValueError, TypeError) as exc:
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
    ) -> list[InstrumentItem]:
        q_norm = q.strip().upper()
        cache_key = (q_norm, bingx_only, limit)
        now_s = time.monotonic()
        hit = self._inst_cache.get(cache_key)
        if hit is not None and (now_s - hit[0]) < 5.0:
            return hit[1]

        sql = """
            SELECT i.symbol, i.exchange_id, i.base, i.quote,
                   COALESCE(lq.volume_24h_usdt, i.volume_24h_usdt) AS volume_24h_usdt,
                   i.tradable_on_bingx, i.tradable_on_bingx_live,
                   i.price_precision, EXISTS(SELECT 1 FROM spot_instruments s
                       WHERE s.futures_symbol=i.symbol AND s.is_active=1) AS has_spot,
                   lq.last_price, lq.price_change_pct_24h
            FROM instruments i
            LEFT JOIN latest_quotes lq ON lq.symbol = i.symbol
            WHERE i.is_active = 1
        """
        params: list[object] = []
        if bingx_only:
            sql += " AND i.tradable_on_bingx = 1"
        if q_norm:
            sql += " AND (UPPER(i.symbol) LIKE ? OR UPPER(i.exchange_id) LIKE ?)"
            like = f"%{q_norm}%"
            params.extend([like, like])
        sql += " ORDER BY i.tradable_on_bingx DESC, i.volume_24h_usdt DESC LIMIT ?;"
        params.append(limit)
        rows = self.market_pool.fetchall(sql, params)
        result = [
            InstrumentItem(
                symbol=str(r["symbol"]),
                exchange_id=str(r["exchange_id"]),
                base=str(r["base"]),
                quote=str(r["quote"]),
                volume_24h_usdt=float(r["volume_24h_usdt"]),
                tradable_on_bingx=bool(r["tradable_on_bingx"]),
                tradable_on_bingx_live=bool(r["tradable_on_bingx_live"]),
                has_spot_1d=bool(r["has_spot"]),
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
    ) -> tuple[OHLCVArrays, list[tuple[int, float, str]], bool]:
        if market == "spot":
            snap = load_spot_market_snapshot(
                self.market_pool, symbol, limit=limit, as_of_open_ts=as_of_open_ts
            )
            if snap is None:
                raise HTTPException(
                    status_code=404, detail=f"No Binance Spot 1D candles for {symbol}"
                )
        else:
            tf_lit: Timeframe = tf if is_timeframe(tf) else "1h"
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
        force_orders = [(fo.ts_ms, fo.price, fo.side) for fo in snap.force_orders]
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
        tf_lit: Timeframe = "1d" if market == "spot" else (tf if is_timeframe(tf) else "1h")
        bar_close_ts = (
            int(ohlcv.close_ts[last_idx])
            if ohlcv.close_ts is not None
            else bar_open_ts + TF_MS[tf_lit] - 1
        )
        oi_count = int(ohlcv.oi_valid.sum()) if ohlcv.oi_valid is not None else 0
        oi_last_ts = (
            int(ohlcv.oi_ts_ms[ohlcv.oi_valid][-1])
            if oi_count > 0 and ohlcv.oi_ts_ms is not None
            else 0
        )
        fo_rev = (
            (len(force_orders), force_orders[-1][0], force_orders[-1][1], force_orders[-1][2])
            if force_orders
            else (0, 0, 0.0, "")
        )
        vol_bars: OHLCVArrays | None = None
        vol_tf = ""
        tick_size = 0.0
        if market == "futures":
            inst_row = self.market_pool.fetchone(
                "SELECT tick_size FROM instruments WHERE symbol = ?;", (symbol,)
            )
            if inst_row is not None and inst_row["tick_size"]:
                tick_size = float(inst_row["tick_size"])
            if tf_lit in ("15m", "1h", "4h", "1d") and len(ohlcv) > 0:
                vol_bars, vol_tf = load_frvp_source_bars(
                    self.market_pool,
                    symbol,
                    tf_lit,
                    min_open_ts=int(ohlcv.open_ts[0]),
                    max_close_ts=bar_close_ts,
                )
        hasher = hashlib.blake2b(digest_size=16)
        hasher.update(ohlcv.open_ts.tobytes())
        if ohlcv.close_ts is not None:
            hasher.update(ohlcv.close_ts.tobytes())
        hasher.update(ohlcv.open.tobytes())
        hasher.update(ohlcv.high.tobytes())
        hasher.update(ohlcv.low.tobytes())
        hasher.update(ohlcv.close.tobytes())
        hasher.update(ohlcv.volume.tobytes())
        hasher.update(ohlcv.quote_volume.tobytes())
        hasher.update(ohlcv.taker_buy_quote_volume.tobytes())
        if ohlcv.open_interest is not None:
            hasher.update(ohlcv.open_interest.tobytes())
        if ohlcv.oi_ts_ms is not None:
            hasher.update(ohlcv.oi_ts_ms.tobytes())
        if ohlcv.oi_valid is not None:
            hasher.update(ohlcv.oi_valid.tobytes())
        aged_zones = ()
        if market == "futures" and len(ohlcv) > 0:
            try:
                aged_entries = load_active_structural_zones(
                    self.market_pool,
                    symbol,
                    tf_lit,
                    before_open_ts=int(ohlcv.open_ts[0]),
                    max_confirmed_ts=bar_close_ts,
                    max_updated_ts=None if as_of_open_ts is None else bar_close_ts,
                )
                aged_zones = tuple(replace(z, confirmed_idx=-1) for z, *_ in aged_entries)
            except sqlite3.OperationalError as exc:
                if "no such table" not in str(exc).lower():
                    LOGGER.warning("structural_zones lookup failed for %s %s: %s", symbol, tf, exc)
        if aged_zones:
            for az in aged_zones:
                hasher.update(
                    f"sz={az.zone_id}:{az.state}:{az.direction}:{az.bottom}:{az.top}:"
                    f"{az.poc}:{az.touches}:{az.swept_ts};".encode()
                )
        hasher.update(f"tick={tick_size};vtf={vol_tf};".encode())
        if vol_bars is not None and len(vol_bars) > 0:
            hasher.update(vol_bars.open_ts.tobytes())
            if vol_bars.close_ts is not None:
                hasher.update(vol_bars.close_ts.tobytes())
            hasher.update(vol_bars.high.tobytes())
            hasher.update(vol_bars.low.tobytes())
            hasher.update(vol_bars.volume.tobytes())
        if force_orders:
            for ts_f, px_f, side_f in force_orders:
                hasher.update(f"{ts_f}:{px_f}:{side_f};".encode())
        content_digest = hasher.digest()
        cache_key = (
            symbol,
            market,
            tf_lit,
            bar_close_ts,
            len(ohlcv),
            int(ohlcv.open_ts[0]),
            oi_available,
            oi_count,
            oi_last_ts,
            fo_rev,
            content_digest,
        )
        with self._ind_lock:
            cached = self._ind_cache.get(cache_key)
            if cached is not None:
                self._ind_cache.move_to_end(cache_key)
                return cached
            liq = compute_liquidity_detector(
                ohlcv,
                market=market,
                symbol=symbol,
                tf=tf_lit,
                volume_bars=vol_bars,
                volume_source_tf=vol_tf,
                tick_size=tick_size,
            )
            if aged_zones:
                existing_ids = {z.zone_id for z in liq.zones}
                extra_zones = tuple(az for az in aged_zones if az.zone_id not in existing_ids)
                if extra_zones:
                    bull = liq.active_bull_count.copy()
                    bear = liq.active_bear_count.copy()
                    for az in extra_zones:
                        if az.direction == "BULL":
                            bull[-1] += 1
                        else:
                            bear[-1] += 1
                    liq = replace(
                        liq,
                        zones=extra_zones + liq.zones,
                        active_bull_count=bull,
                        active_bear_count=bear,
                    )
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
                self._ind_cache.popitem(last=False)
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
            tf_lit: Timeframe = tf if is_timeframe(tf) else "1h"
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

    async def close_http(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _request_kline(self, exchange_id: str, tf: str, market: MarketKind) -> list[Any]:
        if self._session is None:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=2.5))
        url = ("https://api.binance.com/api/v3/klines" if market == "spot"
               else "https://fapi.binance.com/fapi/v1/klines")
        params = {"symbol": exchange_id, "interval": tf, "limit": "1"}
        async with self._session.get(url, params=params) as response:
            response.raise_for_status()
            data = loads(await response.read())
            if not isinstance(data, list) or not data or not isinstance(data[0], list):
                raise ValueError("Invalid kline response")
            return data[0]

    def _forming_source(self, symbol: str, tf: str, market: MarketKind) -> sqlite3.Row | None:
        if market == "spot":
            return self.market_pool.fetchone(
                """SELECT i.exchange_id, c.close_ts, c.close
                   FROM spot_instruments i JOIN spot_candles_1d c ON c.symbol=i.symbol
                   WHERE i.is_active=1 AND (i.symbol=? OR i.futures_symbol=?)
                   ORDER BY c.open_ts DESC LIMIT 1""", (symbol, symbol),
            )
        return self.market_pool.fetchone(
            """SELECT i.exchange_id, c.close_ts, c.close, q.last_price, q.ts_ticker_ms
               FROM instruments i JOIN candles c ON i.symbol=c.symbol
               LEFT JOIN latest_quotes q ON q.symbol=c.symbol
               WHERE c.symbol=? AND c.tf=? ORDER BY c.open_ts DESC LIMIT 1""", (symbol, tf),
        )

    async def fetch_forming_bar(
        self, symbol: str, tf: str, market: MarketKind,
    ) -> FormingBarDto | None:
        """Display only. Coalesce REST calls across tabs, including failed requests."""
        if tf not in COLLECTOR_TFS or (market == "spot" and tf != "1d"):
            return None
        source = await asyncio.to_thread(self._forming_source, symbol, tf, market)
        if source is None:
            return None
        interval = TF_MS[cast(Timeframe, tf)]
        exchange_id = str(source["exchange_id"] or "")
        if not _EXCHANGE_ID_RE.fullmatch(exchange_id):
            LOGGER.warning(
                "Skipping forming bar with invalid exchange_id: %s",
                _sanitize_log_text(exchange_id),
            )
            return None
        key = (exchange_id, tf, market)
        async with self._bar_locks.setdefault(key, asyncio.Lock()):
            now = int(time.time() * 1000)
            opened = now // interval * interval
            if opened <= source["close_ts"]:
                return None
            expires, cached_open, bar = self._forming.get(key, (0, 0, None))
            if time.monotonic() < expires and opened == cached_open:
                return bar
            try:
                row = await self._request_kline(key[0], tf, market)
                bar = parse_forming_bar(row, interval, int(time.time() * 1000))
                if bar is not None:
                    bar.observed_ms = int(time.time() * 1000)
            except (aiohttp.ClientError, TimeoutError, ValueError, TypeError,
                    IndexError, OverflowError) as exc:
                LOGGER.debug(
                    "Live kline unavailable for (%s, %s, %s): %s(%s)",
                    _sanitize_log_text(exchange_id),
                    _sanitize_log_text(tf),
                    _sanitize_log_text(market),
                    type(exc).__name__,
                    _sanitize_log_text(exc),
                )
                bar = None
            now = int(time.time() * 1000)
            opened = now // interval * interval
            if bar is None and market == "futures":
                price = source["last_price"]
                tick = source["ts_ticker_ms"]
                if price and tick and opened <= tick <= min(now + 1_000, opened + interval - 1):
                    o = source["close"]
                    bar = parse_forming_bar(
                        [opened, o, max(o, price), min(o, price), price, 0, opened + interval - 1],
                        interval,
                        now,
                        provisional=True,
                    )
            self._forming[key] = (time.monotonic() + 2.5, opened, bar)
            return bar

    def latest_plan_cursor(self) -> str | None:
        row = self.market_pool.fetchone(
            "SELECT plan_id FROM trade_plans ORDER BY rowid DESC LIMIT 1"
        )
        return str(row["plan_id"]) if row else None

    def plans_after(self, cursor: str | None) -> list[sqlite3.Row]:
        # Seek by insertion order even for tied or out-of-order creation timestamps.
        # Resolve the ID each poll because SQLite can reuse rowids after archive pruning.
        return self.market_pool.fetchall(
            """SELECT plan_id, symbol, tf, direction, created_at_ms FROM trade_plans
               WHERE rowid > COALESCE((SELECT rowid FROM trade_plans WHERE plan_id=?), 0)
               ORDER BY rowid LIMIT 100""", (cursor,),
        )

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
        ctx = load_market_context(self.market_pool, symbol)
        price_ts = ctx.ts_ticker_ms or None
        price_age = ctx.volume_age_ms if price_ts else None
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
            "last_price": ctx.last_price if price_ts else None,
            "context": ctx.model_dump(exclude={"btc"}),
            "price_change_pct_24h": ctx.price_change_pct_24h,
            "price_ts_ms": price_ts,
            "price_age_ms": price_age,
        }

    def scanner_page(
        self, scanner: str, tf: str, limit: int, bingx_only: bool = False,
        side: str | None = None, grade: str | None = None,
    ) -> dict[str, Any]:
        """Read coverage and hits from one SQLite snapshot, including empty scans."""
        spot = scanner == "reversal"
        source = {
            "divergences": "FROM instruments i LEFT JOIN scanner_divergences s",
            "peak_dump": "FROM instruments i LEFT JOIN scanner_peak_dump s",
            "reversal": "FROM spot_instruments i LEFT JOIN scanner_reversal_1d s",
        }[scanner]
        # Only fixed schema fragments are selected here. All values are bound.
        universe = " ".join((
            "WITH universe AS MATERIALIZED (",
            "SELECT i.symbol, s.bar_open_ms, s.bar_close_ms, s.items_json",
            source, "ON s.symbol=i.symbol AND s.tf=? WHERE i.is_active=1",
            "AND i.tradable_on_bingx=1" if bingx_only and not spot else "",
        ))
        order = {
            "divergences": "j.value->>'confirmed_time' DESC, j.value->>'strength'",
            "peak_dump": "j.value->>'time' DESC, abs(j.value->>'z_dev')",
            "reversal": (
                "j.value->>'accumulation' DESC, j.value->>'touch' DESC, "
                "(j.value->>'regime' IN ('RECLAIM','NEAR_FLOOR','BELOW_FLOOR')) DESC, "
                "j.value->>'capitulation'"
            ),
        }[scanner]
        # Partial generations must not borrow older rows.
        hits = """
            ), coverage AS (
                SELECT count(*) AS total, max(bar_open_ms) AS opened,
                       max(bar_close_ms) AS closed FROM universe
            ), current_bar AS MATERIALIZED (
                SELECT u.* FROM universe u JOIN coverage c ON u.bar_open_ms=c.opened
            ), hits AS (
                SELECT j.value AS item FROM current_bar b, json_each(b.items_json) j
                WHERE (? IS NULL OR j.value->>'side' = ?)
                  AND (? IS NULL OR j.value->>'grade' = ?) ORDER BY
        """
        page = """DESC, b.symbol LIMIT ?
            )
            SELECT c.*, (SELECT count(*) FROM current_bar) AS scanned, h.item
            FROM coverage c LEFT JOIN hits h ON 1
        """
        rows = self.market_pool.fetchall(
            " ".join((universe, hits, order, page)), (tf, side, side, grade, grade, limit)
        )
        meta = rows[0]
        return dict(
            market="spot" if spot else "futures", scanned_symbols=meta["scanned"],
            total_symbols=meta["total"], closed_bar_ts=meta["opened"] or 0,
            bar_open_ms=meta["opened"] or 0, bar_close_ms=meta["closed"] or 0,
            computed_at_ms=int(time.time() * 1000),
            items=[loads(r["item"]) for r in rows if r["item"] is not None],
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
        all_rows: list[sqlite3.Row] = []
        open_plan_ids: set[tuple[str, str, str]] = set()
        open_since_by_key: dict[tuple[str, str, str], int] = {}
        if ex_tel.schema_version >= 3 and ex_tel.mode == "LIVE":
            all_rows = self.execution_pool.fetchall(
                """SELECT t.* FROM trades_pnl t
                   JOIN executor_heartbeat h ON t.account_id=h.account_id AND t.mode=h.mode
                   WHERE h.id=1 AND t.mode=? ORDER BY t.closed_at_ms, t.trade_id""",
                (ex_tel.mode,),
            )
            open_pos_rows = self.execution_pool.fetchall(
                """SELECT p.symbol, p.position_side, p.side, p.opened_at_ms FROM positions p
                   JOIN executor_heartbeat h ON p.account_id=h.account_id AND p.mode=h.mode
                   WHERE h.id=1 AND p.mode=? AND p.amount > 0""",
                (ex_tel.mode,),
            )
            for pr in open_pos_rows:
                prd = dict(pr)
                pkey = (str(prd["symbol"]), str(prd["position_side"]), str(prd["side"]))
                opened_ms = int(prd.get("opened_at_ms") or 0)
                prev_ms = open_since_by_key.get(pkey)
                if prev_ms is None or (opened_ms > 0 and (prev_ms == 0 or opened_ms < prev_ms)):
                    open_since_by_key[pkey] = opened_ms
            open_order_rows = self.execution_pool.fetchall(
                """SELECT o.symbol, o.position_side, o.plan_id
                   FROM orders o
                   JOIN executor_heartbeat h ON o.account_id=h.account_id AND o.mode=h.mode
                   LEFT JOIN (
                       SELECT account_id, mode, symbol, position_side, plan_id,
                              SUM(amount) closed_qty
                       FROM trades_pnl GROUP BY account_id, mode, symbol, position_side, plan_id
                   ) t ON t.account_id=o.account_id AND t.mode=o.mode AND t.symbol=o.symbol
                     AND t.position_side=o.position_side AND t.plan_id=o.plan_id
                   WHERE h.id=1 AND o.mode=? AND o.role='ENTRY' AND o.owner='BOT'
                     AND o.plan_id IS NOT NULL AND o.filled > COALESCE(t.closed_qty, 0) + 1e-8""",
                (ex_tel.mode,),
            )
            open_plan_ids = {
                (
                    str(dict(opr)["symbol"]),
                    str(dict(opr)["position_side"]),
                    str(dict(opr)["plan_id"]),
                )
                for opr in open_order_rows
            }

        grouped: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
        for r in all_rows:
            rd = dict(r)
            sym_k, ps_k, side_k = str(rd["symbol"]), str(rd["position_side"]), str(rd["side"])
            plan_id = rd["plan_id"]
            if plan_id and (sym_k, ps_k, str(plan_id)) in open_plan_ids:
                continue
            open_since = open_since_by_key.get((sym_k, ps_k, side_k))
            if open_since is not None and open_since > 0 and int(rd["opened_at_ms"]) >= open_since:
                continue
            cycle_tag = f"plan:{plan_id}" if plan_id else f"open:{int(rd['opened_at_ms'])}"
            key = (sym_k, ps_k, side_k, cycle_tag)
            grouped.setdefault(key, []).append(rd)

        logical_trades: list[TradeRowDto] = []
        for frags in grouped.values():
            if any(int(x.get("fee_incomplete") or 0) != 0 for x in frags):
                continue
            total_amt = sum(float(x["amount"]) for x in frags)
            if total_amt > 0.0:
                entry_px = (
                    sum(float(x["entry_price"]) * float(x["amount"]) for x in frags) / total_amt
                )
                exit_px = (
                    sum(float(x["exit_price"]) * float(x["amount"]) for x in frags) / total_amt
                )
            else:
                entry_px = float(frags[0]["entry_price"])
                exit_px = float(frags[-1]["exit_price"])
            mfe_vals = [float(x["mfe_pct"]) for x in frags if x["mfe_pct"] is not None]
            mae_vals = [float(x["mae_pct"]) for x in frags if x["mae_pct"] is not None]
            last_row = frags[-1]
            logical_trades.append(
                TradeRowDto(
                    trade_id=str(last_row["trade_id"]),
                    symbol=str(last_row["symbol"]),
                    side=str(last_row["side"]),
                    entry_price=entry_px,
                    exit_price=exit_px,
                    amount=total_amt,
                    net_pnl=sum(float(x["net_pnl"]) for x in frags),
                    opened_at_ms=min(int(x["opened_at_ms"]) for x in frags),
                    closed_at_ms=max(int(x["closed_at_ms"]) for x in frags),
                    tf=next((str(x["tf"]) for x in frags if x["tf"] is not None), None),
                    setup_type=next(
                        (str(x["setup_type"]) for x in frags if x["setup_type"] is not None), None
                    ),
                    entry_origin=next(
                        (str(x["entry_origin"]) for x in frags if x["entry_origin"] is not None),
                        None,
                    ),
                    target_source=next(
                        (str(x["target_source"]) for x in frags if x["target_source"] is not None),
                        None,
                    ),
                    policy_version=next(
                        (
                            str(x["policy_version"])
                            for x in frags
                            if x["policy_version"] is not None
                        ),
                        None,
                    ),
                    mfe_pct=max(mfe_vals) if mfe_vals else None,
                    mae_pct=min(mae_vals) if mae_vals else None,
                    excursion_samples=max(int(x["excursion_samples"] or 0) for x in frags),
                )
            )
        logical_trades.sort(key=lambda t: (t.closed_at_ms, t.opened_at_ms, t.trade_id))

        total = len(logical_trades)
        wins = 0
        gross_win = 0.0
        gross_loss = 0.0
        equity = 0.0
        peak = 0.0
        max_dd = 0.0
        for tr in logical_trades:
            pnl = float(tr.net_pnl)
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

        trades = list(reversed(logical_trades[-100:]))
        return TradesSummaryResponse(
            execution_available=True, schema_version=ex_tel.schema_version,
            executor_status=ex_tel.status, executor_mode=ex_tel.mode,
            last_reconcile_ms=ex_tel.last_reconcile_ms, heartbeat_updated_ms=ex_tel.updated_at_ms,
            total_trades=total, winrate_pct=round((wins / total) * 100.0, 2) if total > 0 else 0.0,
            profit_factor=pf, max_drawdown_usdt=round(max_dd, 2),
            net_pnl_usdt=round(equity, 2), trades=trades,
        )

    def load_external_feeds(self) -> dict[str, ExternalFeedDto]:
        rows = self.market_pool.fetchall(
            "SELECT feed_key, source, fetched_at_ms, payload_json FROM external_feed_snapshots"
        )
        out: dict[str, ExternalFeedDto] = {}
        for r in rows:
            payload: dict[str, Any] = {}
            try:
                parsed = loads(str(r["payload_json"] or "{}"))
                if isinstance(parsed, dict):
                    payload = parsed
            except (JSONDecodeError, ValueError, TypeError):
                LOGGER.warning("Ignoring corrupt external feed payload for %s", r["feed_key"])
            key = str(r["feed_key"])
            out[key] = ExternalFeedDto(
                feed_key=key,
                source=str(r["source"]),
                fetched_at_ms=int(r["fetched_at_ms"]),
                payload=payload,
            )
        return out

    def load_spot_plans(
        self, *, capital_usdt: float = 3_000.0, bingx_only: bool = False,
    ) -> SpotPlansResponse:
        weights = self.cfg.execution.spot_pool_weights
        denylist = (
            self.cfg.execution.monitoring_denylist
            if self.cfg.execution.delisting_filter_enabled
            else ()
        )
        raw_items = build_spot_pool_plans(
            self.market_pool,
            capital_usdt=capital_usdt,
            pool_weights=weights,
            bingx_only=bingx_only,
            monitoring_denylist=denylist,
        )
        return SpotPlansResponse(
            capital_usdt=capital_usdt,
            pool_weights=weights,
            items=[SpotPoolPlanDto(**item) for item in raw_items],
        )
