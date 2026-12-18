"""Read-only database runtime & indicator evaluator for pt-delivery."""

from __future__ import annotations

import threading
import time
from typing import Any

import numpy as np
from fastapi import HTTPException

from pt_platform.config import PlatformConfig
from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS, Timeframe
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
from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import load_market_snapshot
from pt_platform.storage.schemas import DELIVERY_SCHEMA_SQL, migrate_delivery_schema


class DeliveryRuntime:
    """Holds read-only pools for market/execution DBs and single-writer for delivery.db."""

    def __init__(self, config: PlatformConfig) -> None:
        self.cfg = config
        self.market_pool = ReadOnlyPool(config.dbs.market_db, pool_size=6)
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
        self._inst_cache: dict[tuple[str, bool, int], tuple[float, list[InstrumentItem]]] = {}
        self._counts_cache: tuple[float, int, int] = (0.0, 0, 0)
        self._div_lock = threading.Lock()
        self._pd_lock = threading.Lock()
        self._rev_lock = threading.Lock()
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
        if self.execution_pool is not None:
            self.execution_pool.close()
        self.delivery_writer.close()

    def load_market_counts(self) -> tuple[int, int]:
        """Return cached `(symbols_count, candles_count)` (15s TTL avoids 1.5M-row scans)."""
        now_s = time.monotonic()
        if (now_s - self._counts_cache[0]) < 15.0 and self._counts_cache[0] > 0.0:
            return self._counts_cache[1], self._counts_cache[2]
        sym_row = self.market_pool.fetchone("SELECT COUNT(*) AS cnt FROM instruments;")
        can_row = self.market_pool.fetchone("SELECT COUNT(*) AS cnt FROM candles;")
        syms = int(sym_row["cnt"]) if sym_row is not None else 0
        cans = int(can_row["cnt"]) if can_row is not None else 0
        self._counts_cache = (now_s, syms, cans)
        return syms, cans

    def _tf_latest_open_ts(self, tf: str) -> int:
        row = self.market_pool.fetchone(
            "SELECT MAX(open_ts) AS mx FROM candles WHERE tf = ?;",
            (tf,),
        )
        return int(row["mx"]) if row is not None and row["mx"] is not None else 0

    def load_collector_telemetry(self) -> CollectorTelemetryDto:
        try:
            row = self.market_pool.fetchone("SELECT * FROM collector_health WHERE id = 1;")
        except Exception:
            return CollectorTelemetryDto()
        if row is None:
            return CollectorTelemetryDto()
        errs: dict[str, int] = {}
        try:
            raw_err = loads(str(row["runtime_errors_json"] or "{}"))
            if isinstance(raw_err, dict):
                errs = {str(k): int(v) for k, v in raw_err.items()}
        except Exception:
            errs = {}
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
    ) -> list[InstrumentItem]:
        q_norm = q.strip().upper()
        cache_key = (q_norm, bingx_only, limit)
        now_s = time.monotonic()
        hit = self._inst_cache.get(cache_key)
        if hit is not None and (now_s - hit[0]) < 5.0:
            return hit[1]

        sql = """
            SELECT i.symbol, i.exchange_id, i.base, i.quote, i.volume_24h_usdt,
                   i.tradable_on_bingx, i.price_precision,
                   mc.last_price, mc.price_change_pct_24h
            FROM instruments i
            LEFT JOIN (
                SELECT m1.symbol, m1.last_price, m1.price_change_pct_24h
                FROM market_context m1
                INNER JOIN (
                    SELECT symbol, MAX(ts_ms) AS max_ts
                    FROM market_context
                    WHERE last_price IS NOT NULL
                    GROUP BY symbol
                ) m2 ON m1.symbol = m2.symbol AND m1.ts_ms = m2.max_ts
            ) mc ON mc.symbol = i.symbol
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
        self, symbol: str, tf: str, limit: int
    ) -> tuple[OHLCVArrays, list[tuple[int, float]], bool]:
        tf_lit: Timeframe = tf if tf in TF_MS else "1h"  # type: ignore[assignment]
        snap = load_market_snapshot(
            self.market_pool, symbol, tf_lit, limit=limit,
            include_oi=True, include_force_orders=True,
        )
        if snap is None:
            raise HTTPException(status_code=404, detail=f"No candles for {symbol} {tf}")
        oi_arr = snap.oi_value if bool(np.any(snap.oi_valid)) else None
        ohlcv = OHLCVArrays(
            open_ts=snap.open_ts,
            open=snap.open,
            high=snap.high,
            low=snap.low,
            close=snap.close,
            volume=snap.volume,
            quote_volume=snap.quote_volume,
            taker_buy_quote_volume=snap.taker_buy_quote_volume,
            open_interest=oi_arr,
            close_ts=snap.close_ts,
            oi_ts_ms=snap.oi_ts_ms,
            oi_valid=snap.oi_valid,
        )
        force_orders = [(fo.ts_ms, fo.price) for fo in snap.force_orders]
        return ohlcv, force_orders, snap.oi_available

    def load_ohlcv(
        self, symbol: str, tf: str, limit: int
    ) -> tuple[OHLCVArrays, list[tuple[int, float]]]:
        ohlcv, force_orders, _ = self.load_snapshot(symbol, tf, limit)
        return ohlcv, force_orders

    def load_candles_only(self, symbol: str, tf: str, limit: int) -> OHLCVArrays:
        """Fast path for /api/candles (skips OI & force_orders queries)."""
        tf_lit: Timeframe = tf if tf in TF_MS else "1h"  # type: ignore[assignment]
        snap = load_market_snapshot(
            self.market_pool, symbol, tf_lit, limit=limit,
            include_oi=False, include_force_orders=False,
        )
        if snap is None:
            raise HTTPException(status_code=404, detail=f"No candles for {symbol} {tf}")
        return OHLCVArrays(
            open_ts=snap.open_ts,
            open=snap.open,
            high=snap.high,
            low=snap.low,
            close=snap.close,
            volume=snap.volume,
            quote_volume=snap.quote_volume,
            taker_buy_quote_volume=snap.taker_buy_quote_volume,
            close_ts=snap.close_ts,
        )

    def load_latest_bar_and_price(self, symbol: str, tf: str) -> dict[str, Any] | None:
        """Return unmodified last closed bar + separate live last_price & age (P0.2 fix)."""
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
        mc = self.market_pool.fetchone(
            """
            SELECT last_price, ts_ms, ts_ticker_ms FROM market_context
            WHERE symbol = ? AND last_price IS NOT NULL
            ORDER BY ts_ms DESC LIMIT 1;
            """,
            (symbol,),
        )
        now_ms = int(time.time() * 1000)
        last_p = float(mc["last_price"]) if mc is not None else float(row["close"])
        price_ts = (
            int(mc["ts_ticker_ms"] or mc["ts_ms"])
            if mc is not None
            else int(row["close_ts"])
        )
        return {
            "closed_bar": {
                "time": int(row["open_ts"]) // 1000,
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": float(row["volume"]),
            },
            "last_price": last_p,
            "price_ts_ms": price_ts,
            "price_age_ms": max(now_ms - price_ts, 0),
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
        oi_arr = snap.oi_value if (include_oi and bool(np.any(snap.oi_valid))) else None
        return OHLCVArrays(
            open_ts=snap.open_ts,
            open=snap.open,
            high=snap.high,
            low=snap.low,
            close=snap.close,
            volume=snap.volume,
            quote_volume=snap.quote_volume,
            taker_buy_quote_volume=snap.taker_buy_quote_volume,
            open_interest=oi_arr,
            close_ts=snap.close_ts,
            oi_ts_ms=snap.oi_ts_ms,
            oi_valid=snap.oi_valid,
        )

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
            inst_rows = self.market_pool.fetchall(
                """
                SELECT symbol FROM instruments WHERE is_active = 1
                ORDER BY tradable_on_bingx DESC, volume_24h_usdt DESC LIMIT ?;
                """,
                (limit,),
            )
            items: list[DivergenceDto] = []
            scanned = 0
            for row in inst_rows:
                sym = str(row["symbol"])
                ohlcv = self._load_scan_bars(sym, tf, 260)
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
            resp = DivergencesScannerResponse(tf=tf, scanned_symbols=scanned, items=items[:200])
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
        inst_rows = self.market_pool.fetchall(
            """
            SELECT symbol FROM instruments WHERE is_active = 1
            ORDER BY tradable_on_bingx DESC, volume_24h_usdt DESC LIMIT ?;
            """,
            (limit,),
        )
        items: list[PeakDumpScannerItemDto] = []
        scanned = 0
        for row in inst_rows:
            sym = str(row["symbol"])
            ohlcv = self._load_scan_bars(sym, tf, 260, include_oi=True)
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
        resp = PeakDumpScannerResponse(tf=tf, scanned_symbols=scanned, items=items[:150])
        if len(self._pd_cache) > 16:
            self._pd_cache.clear()
        self._pd_cache[key] = resp
        return resp

    def scan_reversal_zones(self, limit: int) -> ReversalScannerResponse:
        tf_ver = self._tf_latest_open_ts("1d")
        key = (tf_ver, limit)
        cached = self._rev_cache.get(key)
        if cached is not None:
            return cached
        inst_rows = self.market_pool.fetchall(
            """
            SELECT symbol FROM instruments WHERE is_active = 1
            ORDER BY tradable_on_bingx DESC, volume_24h_usdt DESC LIMIT ?;
            """,
            (limit,),
        )
        items: list[ReversalScannerItemDto] = []
        scanned = 0
        for row in inst_rows:
            sym = str(row["symbol"])
            ohlcv = self._load_scan_bars(sym, "1d", 365)
            if ohlcv is None:
                continue
            scanned += 1
            res = compute_reversal_zones(ohlcv)
            cap = float(res.capitulation_index[-1])
            touch = bool(res.touch_signal[-1])
            accum = bool(res.accumulation_bar[-1])
            if cap >= 45.0 or touch or accum:
                items.append(
                    ReversalScannerItemDto(
                        symbol=sym, close=float(ohlcv.close[-1]),
                        macro_floor=float(res.macro_floor[-1]),
                        drawdown_pct=round(float(res.drawdown_pct[-1]), 2),
                        capitulation=round(cap, 2),
                        touch=touch, accumulation=accum, status=res.status,
                    )
                )
        items.sort(key=lambda x: (x.accumulation, x.touch, x.capitulation), reverse=True)
        resp = ReversalScannerResponse(scanned_symbols=scanned, items=items[:150])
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
