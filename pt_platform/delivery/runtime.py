"""Read-only database runtime & indicator evaluator for pt-delivery."""

from __future__ import annotations

import numpy as np
from fastapi import HTTPException

from pt_platform.config import PlatformConfig
from pt_platform.delivery.schemas import (
    DivergenceDto,
    DivergencesScannerResponse,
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
from pt_platform.storage.schemas import DELIVERY_SCHEMA_SQL


class DeliveryRuntime:
    """Holds read-only pools for market/execution DBs and single-writer for delivery.db."""

    def __init__(self, config: PlatformConfig) -> None:
        self.cfg = config
        self.market_pool = ReadOnlyPool(config.dbs.market_db, pool_size=4)
        self.execution_pool: ReadOnlyPool | None = (
            ReadOnlyPool(config.dbs.execution_db, pool_size=2)
            if config.dbs.execution_db.is_file()
            else None
        )
        self.delivery_writer = DBWriter(config.dbs.delivery_db)
        self.delivery_writer.init_schema(DELIVERY_SCHEMA_SQL)
        self._div_cache: dict[tuple[int, str, int], DivergencesScannerResponse] = {}
        self._pd_cache: dict[tuple[int, str, int], PeakDumpScannerResponse] = {}
        self._rev_cache: dict[tuple[int, int], ReversalScannerResponse] = {}

    def close(self) -> None:
        self.market_pool.close()
        if self.execution_pool is not None:
            self.execution_pool.close()
        self.delivery_writer.close()

    def load_instruments(
        self,
        *,
        q: str,
        bingx_only: bool,
        limit: int,
    ) -> list[InstrumentItem]:
        q_norm = q.strip().upper()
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
        return [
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

    def load_ohlcv(
        self,
        symbol: str,
        tf: str,
        limit: int,
    ) -> tuple[OHLCVArrays, list[tuple[int, float]]]:
        rows = self.market_pool.fetchall(
            """
            SELECT open_ts, open, high, low, close, volume, quote_volume, taker_buy_quote_volume
            FROM candles
            WHERE symbol = ? AND tf = ?
            ORDER BY open_ts DESC
            LIMIT ?;
            """,
            (symbol, tf, limit),
        )
        if not rows:
            raise HTTPException(status_code=404, detail=f"No candles for {symbol} {tf}")
        rows.reverse()

        open_ts = np.array([int(r["open_ts"]) for r in rows], dtype=np.int64)
        open_p = np.array([float(r["open"]) for r in rows], dtype=np.float64)
        high = np.array([float(r["high"]) for r in rows], dtype=np.float64)
        low = np.array([float(r["low"]) for r in rows], dtype=np.float64)
        close = np.array([float(r["close"]) for r in rows], dtype=np.float64)
        volume = np.array([float(r["volume"]) for r in rows], dtype=np.float64)
        q_vol = np.array([float(r["quote_volume"]) for r in rows], dtype=np.float64)
        tb_qv = np.array([float(r["taker_buy_quote_volume"]) for r in rows], dtype=np.float64)

        min_ts = int(open_ts[0])
        oi_rows = self.market_pool.fetchall(
            """
            SELECT ts_ms, open_interest
            FROM market_context
            WHERE symbol = ? AND ts_ms >= ? AND open_interest IS NOT NULL AND open_interest > 0
            ORDER BY ts_ms ASC;
            """,
            (symbol, min_ts),
        )
        oi_arr: np.ndarray | None = None
        if oi_rows:
            oi_ts = np.array([int(r["ts_ms"]) for r in oi_rows], dtype=np.int64)
            oi_vals = np.array([float(r["open_interest"]) for r in oi_rows], dtype=np.float64)
            idx = np.searchsorted(oi_ts, open_ts, side="right") - 1
            mapped = np.where(idx >= 0, oi_vals[np.maximum(idx, 0)], 0.0)
            if bool(np.any(mapped > 0)):
                oi_arr = mapped

        fo_rows = self.market_pool.fetchall(
            """
            SELECT ts_ms, quote_qty
            FROM force_orders
            WHERE symbol = ? AND ts_ms >= ?
            ORDER BY ts_ms ASC;
            """,
            (symbol, min_ts),
        )
        force_orders = [(int(r["ts_ms"]), float(r["quote_qty"])) for r in fo_rows]

        ohlcv = OHLCVArrays(
            open_ts=open_ts,
            open=open_p,
            high=high,
            low=low,
            close=close,
            volume=volume,
            quote_volume=q_vol,
            taker_buy_quote_volume=tb_qv,
            open_interest=oi_arr,
        )
        return ohlcv, force_orders

    def scan_divergences(self, tf: str, limit: int) -> DivergencesScannerResponse:
        dv = self.market_pool.data_version()
        key = (dv, tf, limit)
        cached = self._div_cache.get(key)
        if cached is not None:
            return cached

        inst_rows = self.market_pool.fetchall(
            """
            SELECT symbol
            FROM instruments
            WHERE is_active = 1
            ORDER BY tradable_on_bingx DESC, volume_24h_usdt DESC
            LIMIT ?;
            """,
            (limit,),
        )
        items: list[DivergenceDto] = []
        scanned = 0
        for row in inst_rows:
            sym = str(row["symbol"])
            bars = self.market_pool.fetchall(
                """
                SELECT open_ts, open, high, low, close, volume, quote_volume, taker_buy_quote_volume
                FROM candles
                WHERE symbol = ? AND tf = ?
                ORDER BY open_ts DESC
                LIMIT 260;
                """,
                (sym, tf),
            )
            if len(bars) < 40:
                continue
            scanned += 1
            bars.reverse()
            ohlcv = OHLCVArrays(
                open_ts=np.array([int(r["open_ts"]) for r in bars], dtype=np.int64),
                open=np.array([float(r["open"]) for r in bars], dtype=np.float64),
                high=np.array([float(r["high"]) for r in bars], dtype=np.float64),
                low=np.array([float(r["low"]) for r in bars], dtype=np.float64),
                close=np.array([float(r["close"]) for r in bars], dtype=np.float64),
                volume=np.array([float(r["volume"]) for r in bars], dtype=np.float64),
                quote_volume=np.array([float(r["quote_volume"]) for r in bars], dtype=np.float64),
                taker_buy_quote_volume=np.array(
                    [float(r["taker_buy_quote_volume"]) for r in bars],
                    dtype=np.float64,
                ),
            )
            res = compute_divergences(ohlcv)
            min_confirm = max(0, len(bars) - 35)
            for sig in res.signals:
                if sig.confirmed_idx < min_confirm:
                    continue
                items.append(
                    DivergenceDto(
                        symbol=sym,
                        tf=tf,
                        kind=sig.kind,
                        metric=sig.metric,
                        pivot1_time=sig.pivot1_ts // 1000,
                        pivot2_time=sig.pivot2_ts // 1000,
                        confirmed_time=sig.confirmed_ts // 1000,
                        price1=sig.price1,
                        price2=sig.price2,
                        osc1=round(sig.osc1, 4),
                        osc2=round(sig.osc2, 4),
                        strength=sig.strength,
                    )
                )

        items.sort(key=lambda d: (d.confirmed_time, d.strength), reverse=True)
        resp = DivergencesScannerResponse(tf=tf, scanned_symbols=scanned, items=items[:200])
        if len(self._div_cache) > 16:
            self._div_cache.clear()
        self._div_cache[key] = resp
        return resp

    def _load_scan_bars(self, sym: str, tf: str, limit: int) -> OHLCVArrays | None:
        bars = self.market_pool.fetchall(
            """
            SELECT open_ts, open, high, low, close, volume, quote_volume, taker_buy_quote_volume
            FROM candles
            WHERE symbol = ? AND tf = ?
            ORDER BY open_ts DESC
            LIMIT ?;
            """,
            (sym, tf, limit),
        )
        if len(bars) < 40:
            return None
        bars.reverse()
        return OHLCVArrays(
            open_ts=np.array([int(r["open_ts"]) for r in bars], dtype=np.int64),
            open=np.array([float(r["open"]) for r in bars], dtype=np.float64),
            high=np.array([float(r["high"]) for r in bars], dtype=np.float64),
            low=np.array([float(r["low"]) for r in bars], dtype=np.float64),
            close=np.array([float(r["close"]) for r in bars], dtype=np.float64),
            volume=np.array([float(r["volume"]) for r in bars], dtype=np.float64),
            quote_volume=np.array([float(r["quote_volume"]) for r in bars], dtype=np.float64),
            taker_buy_quote_volume=np.array(
                [float(r["taker_buy_quote_volume"]) for r in bars],
                dtype=np.float64,
            ),
        )

    def scan_peak_dump(self, tf: str, limit: int) -> PeakDumpScannerResponse:
        dv = self.market_pool.data_version()
        key = (dv, tf, limit)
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
            ohlcv = self._load_scan_bars(sym, tf, 180)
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
                        symbol=sym,
                        tf=tf,
                        side=ev.side,
                        grade=ev.grade,
                        time=ev.open_ts // 1000,
                        price=ev.price,
                        z_dev=ev.z_dev,
                        rsi7=ev.rsi7,
                        v_spike=ev.v_spike,
                        status=res.status,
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
        dv = self.market_pool.data_version()
        key = (dv, limit)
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
                        symbol=sym,
                        close=float(ohlcv.close[-1]),
                        macro_floor=float(res.macro_floor[-1]),
                        drawdown_pct=round(float(res.drawdown_pct[-1]), 2),
                        capitulation=round(cap, 2),
                        touch=touch,
                        accumulation=accum,
                        status=res.status,
                    )
                )
        items.sort(key=lambda x: (x.accumulation, x.touch, x.capitulation), reverse=True)
        resp = ReversalScannerResponse(scanned_symbols=scanned, items=items[:150])
        if len(self._rev_cache) > 8:
            self._rev_cache.clear()
        self._rev_cache[key] = resp
        return resp

    def load_trades_summary(self) -> TradesSummaryResponse:
        if self.execution_pool is None:
            return TradesSummaryResponse(
                execution_available=False,
                total_trades=0,
                winrate_pct=0.0,
                profit_factor=0.0,
                max_drawdown_usdt=0.0,
                net_pnl_usdt=0.0,
                trades=[],
            )
        rows = self.execution_pool.fetchall(
            """
            SELECT trade_id, symbol, side, entry_price, exit_price, amount, net_pnl, closed_at_ms
            FROM trades_pnl
            ORDER BY closed_at_ms DESC
            LIMIT 100;
            """
        )
        trades = [
            TradeRowDto(
                trade_id=str(r["trade_id"]),
                symbol=str(r["symbol"]),
                side=str(r["side"]),
                entry_price=float(r["entry_price"]),
                exit_price=float(r["exit_price"]),
                amount=float(r["amount"]),
                net_pnl=float(r["net_pnl"]),
                closed_at_ms=int(r["closed_at_ms"]),
            )
            for r in rows
        ]
        total = len(trades)
        wins = sum(1 for t in trades if t.net_pnl > 0)
        gross_win = sum(t.net_pnl for t in trades if t.net_pnl > 0)
        gross_loss = abs(sum(t.net_pnl for t in trades if t.net_pnl < 0))
        pf = (
            round(gross_win / gross_loss, 2)
            if gross_loss > 0
            else (99.0 if gross_win > 0 else 0.0)
        )
        equity = 0.0
        peak = 0.0
        max_dd = 0.0
        for t in reversed(trades):
            equity += t.net_pnl
            peak = max(peak, equity)
            max_dd = max(max_dd, peak - equity)
        return TradesSummaryResponse(
            execution_available=True,
            total_trades=total,
            winrate_pct=round((wins / total) * 100.0, 2) if total > 0 else 0.0,
            profit_factor=pf,
            max_drawdown_usdt=round(max_dd, 2),
            net_pnl_usdt=round(sum(t.net_pnl for t in trades), 2),
            trades=trades,
        )
