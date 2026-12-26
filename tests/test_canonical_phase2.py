"""Phase 2 regression tests: pre-pub gate, monitoring denylist, HTF, structural_zones, recovery."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from pt_platform.collector.service import CollectorService
from pt_platform.collector.signal_tracker import track_signals
from pt_platform.config import (
    DEFAULT_MONITORING_DENYLIST,
    DatabasePaths,
    ExecutionConfig,
    PlatformConfig,
    is_symbol_in_monitoring_denylist,
    monitoring_denylist_age_days,
)
from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import TF_MS, Candle, Instrument, TickerSnapshot, TradePlan
from pt_platform.execution.bingx_gateway import BingXGateway
from pt_platform.execution.protection import StopRisk
from pt_platform.indicators.accumulation import compact_body_range
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityZone,
    _find_squeeze_in_direction,
)
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import ensure_execution_schema
from pt_platform.storage.recovery import recovery_trigger
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema
from pt_platform.storage.structural_zones import sync_structural_zones
from pt_platform.strategies.common import StrategyEvaluation, StrategyPolicy
from pt_platform.strategies.higher_timeframes import Context, Frame, htf_structural_trend

_ALL_8_MONITORING = ("BB", "JOE", "MANTRA", "RVN", "SAGA", "STRAX", "TNSR", "WAXP")


def test_monitoring_denylist_blocks_all_8_coins_and_computes_age(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert set(_ALL_8_MONITORING).issubset(set(DEFAULT_MONITORING_DENYLIST))
    gw = BingXGateway.__new__(BingXGateway)
    monkeypatch.setattr(gw, "_cfg", ExecutionConfig(), raising=False)
    monkeypatch.setattr(gw, "_ex", SimpleNamespace(markets={}), raising=False)
    for base in _ALL_8_MONITORING:
        sym = f"{base}/USDT:USDT"
        assert is_symbol_in_monitoring_denylist(sym, DEFAULT_MONITORING_DENYLIST) is True
        assert gw.is_market_delisting_or_monitoring(sym) is True
    assert is_symbol_in_monitoring_denylist("BTC/USDT:USDT", DEFAULT_MONITORING_DENYLIST) is False
    assert gw.is_market_delisting_or_monitoring("BTC/USDT:USDT") is False
    assert monitoring_denylist_age_days("2026-12-24", today=date(2026, 12, 26)) == 2


def test_htf_structural_trend_ignores_invalidated_pp() -> None:
    bull_ok = LiquidityZone(
        zone_id="pp1",
        kind="PP",
        construct="PP_TRUE",
        direction="BULL",
        state="ACTIVE",
        start_idx=5,
        end_idx=6,
        confirmed_idx=10,
        start_ts=100,
        end_ts=200,
        confirmed_ts=300,
        top=105.0,
        bottom=100.0,
        poc=102.5,
        touches=1,
    )
    bear_inv = LiquidityZone(
        zone_id="pp2",
        kind="PP",
        construct="PP_TRUE",
        direction="BEAR",
        state="INVALIDATED",
        start_idx=15,
        end_idx=16,
        confirmed_idx=20,
        start_ts=400,
        end_ts=500,
        confirmed_ts=600,
        top=110.0,
        bottom=106.0,
        poc=108.0,
        touches=1,
    )
    ctx_with_prior = Context(
        frames=(Frame(tf="1h", close_ms=1000, zones=(bull_ok, bear_inv)),),
    )
    assert htf_structural_trend(ctx_with_prior, "15m") == "BULL"

    ctx_only_inv = Context(
        frames=(Frame(tf="1h", close_ms=1000, zones=(bear_inv,)),),
    )
    assert htf_structural_trend(ctx_only_inv, "15m") == "NEUTRAL"


def test_double_trap_l2_squeeze_checks_va_not_outer_box() -> None:
    upper = LiquidityZone(
        zone_id="u",
        kind="BASE",
        construct="PURE_BASE",
        direction="BULL",
        state="ACTIVE",
        start_idx=20,
        end_idx=25,
        confirmed_idx=26,
        start_ts=20,
        end_ts=25,
        confirmed_ts=26,
        top=110.0,
        bottom=105.0,
        poc=108.0,
        touches=4,
        val=107.0,
        vah=109.0,
    )
    deep = LiquidityZone(
        zone_id="d",
        kind="BASE",
        construct="PURE_BASE",
        direction="BULL",
        state="ACTIVE",
        start_idx=1,
        end_idx=5,
        confirmed_idx=6,
        start_ts=1,
        end_ts=5,
        confirmed_ts=6,
        top=104.0,
        bottom=95.0,
        poc=99.0,
        touches=4,
        val=98.0,
        vah=100.0,
    )
    # Wick touches deep outer box [100..104] WITHOUT entering VA [98..100] -> None
    assert _find_squeeze_in_direction(upper, [deep], 106.0, 102.0, "BULL", 30) is None
    # Wick enters VA [98..100] -> matches index 0
    assert _find_squeeze_in_direction(upper, [deep], 106.0, 99.5, "BULL", 30) == 0


def test_compact_body_range_rejects_directional_drift() -> None:
    opens = [100.0 + i * 0.2 for i in range(12)]
    closes = [100.1 + i * 0.2 for i in range(12)]
    # Clear upward drift -> must not be classified as a horizontal compact body range
    assert compact_body_range(opens, closes, 11, 0, atr=5.0, min_touches=3) is None


def test_structural_zones_persists_beyond_500_bars_and_records_chopped(tmp_path: Path) -> None:
    db_path = tmp_path / "market.db"
    step = TF_MS["15m"]
    with DBWriter(db_path) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        zone = LiquidityZone(
            zone_id="futures:BTC/USDT:USDT:15m:BASE:0:10",
            kind="BASE",
            construct="PURE_BASE",
            direction="BULL",
            state="ACTIVE",
            start_idx=0,
            end_idx=5,
            confirmed_idx=6,
            start_ts=0,
            end_ts=5 * step,
            confirmed_ts=7 * step - 1,
            top=102.0,
            bottom=98.0,
            poc=100.0,
            touches=4,
            val=99.0,
            vah=101.0,
        )
        t_init = np.arange(10, dtype=np.int64) * step
        c_init = t_init + step - 1
        ohlcv_init = OHLCVArrays(
            open_ts=t_init,
            open=np.full(10, 105.0),
            high=np.full(10, 106.0),
            low=np.full(10, 104.0),
            close=np.full(10, 105.0),
            volume=np.full(10, 100.0),
            quote_volume=np.full(10, 10_500.0),
            taker_buy_quote_volume=np.full(10, 5_250.0),
            close_ts=c_init,
        )
        def _liq_res(zones: tuple[LiquidityZone, ...]) -> LiquidityDetectorResult:
            z_int = np.zeros(10, dtype=np.int64)
            z_bool = np.zeros(10, dtype=bool)
            return LiquidityDetectorResult(
                zones=zones,
                active_bull_count=z_int,
                active_bear_count=z_int,
                pp_signal=z_int,
                trap_signal=z_int,
                double_trap_signal=z_int,
                mitigated_signal=z_bool,
                wick_poke_signal=z_int,
                first_touch_events=(),
            )

        empty_res = _liq_res((zone,))
        aged = sync_structural_zones(
            writer, "BTC/USDT:USDT", "15m", empty_res, ohlcv_init, now_ms=int(c_init[-1])
        )
        assert aged == ()

        # Shift window 600 bars later while price remains above zone -> zone stays ACTIVE
        t_far = (np.arange(600, 610, dtype=np.int64)) * step
        c_far = t_far + step - 1
        ohlcv_far = OHLCVArrays(
            open_ts=t_far,
            open=np.full(10, 108.0),
            high=np.full(10, 109.0),
            low=np.full(10, 107.0),
            close=np.full(10, 108.0),
            volume=np.full(10, 100.0),
            quote_volume=np.full(10, 10_800.0),
            taker_buy_quote_volume=np.full(10, 5_400.0),
            close_ts=c_far,
        )
        aged_far = sync_structural_zones(
            writer,
            "BTC/USDT:USDT",
            "15m",
            _liq_res(()),
            ohlcv_far,
            now_ms=int(c_far[-1]),
        )
        assert len(aged_far) == 1
        assert aged_far[0].zone_id == zone.zone_id
        assert aged_far[0].state == "ACTIVE"

        # Now chop inside the aged zone for 5 bars -> transitions to CHOPPED in DB
        t_chop = (np.arange(610, 620, dtype=np.int64)) * step
        c_chop = t_chop + step - 1
        ohlcv_chop = OHLCVArrays(
            open_ts=t_chop,
            open=np.full(10, 100.0),
            high=np.full(10, 101.0),
            low=np.full(10, 99.0),
            close=np.full(10, 100.0),
            volume=np.full(10, 100.0),
            quote_volume=np.full(10, 10_000.0),
            taker_buy_quote_volume=np.full(10, 5_000.0),
            close_ts=c_chop,
        )
        aged_after = sync_structural_zones(
            writer,
            "BTC/USDT:USDT",
            "15m",
            _liq_res(()),
            ohlcv_chop,
            now_ms=int(c_chop[-1]),
        )
        assert aged_after == ()
        row = writer.fetchone(
            "SELECT state, swept_ts FROM structural_zones WHERE zone_id=?",
            (zone.zone_id,),
        )
        assert row is not None and row[0] == "CHOPPED" and row[1] is not None


def test_signal_tracker_recovery_be_and_chopped_parity(tmp_path: Path) -> None:
    db_path = tmp_path / "market.db"
    step = TF_MS["15m"]
    t0 = 1_700_000_000_000 // step * step
    with DBWriter(db_path) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        meta = dumps_str(
            {
                "zone_id": "z_atom",
                "zone_val": 99.0,
                "zone_vah": 101.0,
                "zone_bottom": 98.0,
                "zone_top": 102.0,
                "structure_type": "PURE_BASE",
                "entry_source": "POC",
                "tp_source": "TARGET",
                "net_rr": 3.0,
                "volume_24h_usdt": 50_000_000.0,
            }
        )
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO instruments (
                    symbol, exchange_id, base, quote, tick_size, step_size,
                    min_qty, min_notional, price_precision, amount_precision,
                    volume_24h_usdt, tradable_on_bingx, is_active, updated_at_ms
                ) VALUES ('ATOM/USDT:USDT', 'ATOMUSDT', 'ATOM', 'USDT', 0.01, 0.1,
                          0.1, 5.0, 2, 1, 50000000.0, 1, 1, ?)""",
                (t0,),
            )
            conn.execute(
                """INSERT INTO trade_plans (
                    plan_id, symbol, tf, strategy, strategy_bar_ts, direction,
                    entry_mode, entry_price, sl_price, tp_price, created_at_ms,
                    expires_at_ms, risk_scale, reason, meta_json
                ) VALUES ('p_atom', 'ATOM/USDT:USDT', '15m', 'profile_strategy', ?, 'SHORT',
                          'POST_ONLY', 100.0, 105.0, 85.0, ?, 0, 0.5, 'test', ?)""",
                (t0, t0 + step - 1, meta),
            )
            # Bars:
            # 1: fills SHORT at 100.0
            # 2: full body above vah=101.0 (101.5 -> 102.5) without hitting SL=105
            # 3: 2nd full body above vah=101 (102 -> 103) triggers RECOVERY_BE_ON_RETEST (TP)
            # 4: retests back down to 99.5 (<= rec_be ~99.91) -> oms_be_hit=1!
            # 5: hits SL=105.0 -> static result_r < 0, oms_result_r ~ 0!
            candles = [
                (t0 + step, t0 + 2 * step - 1, 99.8, 100.5, 99.5, 100.2),
                (t0 + 2 * step, t0 + 3 * step - 1, 101.5, 103.0, 101.2, 102.5),
                (t0 + 3 * step, t0 + 4 * step - 1, 102.0, 103.5, 101.8, 103.0),
                (t0 + 4 * step, t0 + 5 * step - 1, 102.5, 102.8, 99.2, 101.0),
                (t0 + 5 * step, t0 + 6 * step - 1, 101.5, 105.5, 101.2, 105.2),
            ]
            conn.executemany(
                """INSERT INTO candles (
                    symbol, tf, open_ts, close_ts, open, high, low, close,
                    volume, quote_volume, taker_buy_quote_volume, trades_count
                ) VALUES ('ATOM/USDT:USDT', '15m', ?, ?, ?, ?, ?, ?, 100, 10000, 5000, 10)""",
                candles,
            )
            # Also seed 5m bars covering the exact same span for contiguous tracking
            m5 = TF_MS["5m"]
            for o_ts, _c_ts, o, h, lo, c in candles:
                for k in range(3):
                    bt = o_ts + k * m5
                    conn.execute(
                        """INSERT INTO candles (
                            symbol, tf, open_ts, close_ts, open, high, low, close,
                            volume, quote_volume, taker_buy_quote_volume, trades_count
                        ) VALUES ('ATOM/USDT:USDT', '5m', ?, ?, ?, ?, ?, ?, 30, 3000, 1500, 3)""",
                        (bt, bt + m5 - 1, o, h, lo, c),
                    )
        policy = StrategyPolicy()
        # Step through bar 1 (fill), bar 3 (trigger), bar 4 (BE retest), bar 5 (SL hit)
        track_signals(writer, policy, now_ms=t0 + 2 * step - 1, catch_up=True)
        track_signals(writer, policy, now_ms=t0 + 4 * step - 1)
        trig = recovery_trigger(
            writer,
            symbol="ATOM/USDT:USDT",
            tf="15m",
            meta_json=meta,
            filled_at_ms=t0 + 2 * step - 1,
            as_of_ms=t0 + 4 * step - 1,
            is_long=False,
            stop=105.0,
        )
        assert trig is not None and trig.close_ts == t0 + 4 * step - 1
        track_signals(writer, policy, now_ms=t0 + 5 * step - 1)
        track_signals(writer, policy, now_ms=t0 + 6 * step - 1)
        out = writer.fetchone(
            "SELECT status, result_r, oms_be_hit, oms_result_r "
            "FROM signal_outcomes WHERE plan_id='p_atom'"
        )
        assert out is not None
        assert out["status"] == "HIT_SL"
        assert float(out["result_r"]) < -0.9
        assert int(out["oms_be_hit"]) == 1
        assert abs(float(out["oms_result_r"])) < 0.05


def test_pre_publication_gate_rejects_low_vol_non_bingx_and_monitoring(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dbs = DatabasePaths(tmp_path / "m.db", tmp_path / "e.db", tmp_path / "d.db")
    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    svc = CollectorService(cfg)
    svc._writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    try:
        t0 = 1_700_000_000_000 // TF_MS["15m"] * TF_MS["15m"]
        step = TF_MS["15m"]
        rows = [
            (
                "LOW/USDT:USDT",
                "15m",
                t0 + i * step,
                t0 + (i + 1) * step - 1,
                100.0,
                101.0,
                99.0,
                100.0,
                10.0,
                1000.0,
                500.0,
                5,
            )
            for i in range(40)
        ]
        with svc._writer.transaction() as conn:
            conn.executemany(
                """INSERT INTO candles (
                    symbol, tf, open_ts, close_ts, open, high, low, close,
                    volume, quote_volume, taker_buy_quote_volume, trades_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                rows,
            )
            conn.execute(
                """INSERT INTO instruments (
                    symbol, exchange_id, base, quote, tick_size, step_size,
                    min_qty, min_notional, price_precision, amount_precision,
                    volume_24h_usdt, tradable_on_bingx, is_active, updated_at_ms
                ) VALUES ('LOW/USDT:USDT', 'LOWUSDT', 'LOW', 'USDT', 0.01, 0.1,
                          0.1, 5.0, 2, 1, 1000000.0, 1, 1, ?)""",
                (t0,),
            )

        def _fake_eval(**kwargs: object) -> StrategyEvaluation:
            sym = str(kwargs["symbol"])
            bar_open = t0 + 39 * step
            bar_close = bar_open + step - 1
            return StrategyEvaluation(
                strategy="profile_strategy",
                status="PLAN_FORMED",
                reason_code="OK",
                direction="LONG",
                plan=TradePlan(
                    plan_id=f"p_{sym}",
                    symbol=sym,
                    tf="15m",
                    strategy="profile_strategy",
                    strategy_bar_ts=bar_open,
                    direction="LONG",
                    entry_mode="POST_ONLY",
                    entry_price=100.0,
                    sl_price=98.0,
                    tp_price=106.0,
                    created_at_ms=bar_close,
                    expires_at_ms=0,
                    risk_scale=0.5,
                    reason="test",
                    meta_json=dumps_str({"zone_id": f"z_{sym}", "ma_confluence": []}),
                ),
            )

        import pt_platform.collector.service as col_svc_mod

        monkeypatch.setattr(col_svc_mod, "evaluate_profile_strategy_detailed", _fake_eval)

        from pt_platform.collector.close_batch import CloseBatch

        svc._batch = CloseBatch()
        last_c = Candle(
            "LOW/USDT:USDT", "15m", t0 + 39 * step, t0 + 40 * step - 1,
            100.0, 101.0, 99.0, 100.0, 10.0, 1000.0, 500.0, 5,
        )
        # 1. LOW_VOLUME (< $5M for LONG)
        svc._inst_map["LOW/USDT:USDT"] = Instrument(
            "LOW/USDT:USDT", "LOWUSDT", "LOW", "USDT", 0.01, 0.1, 0.1, 5.0,
            2, 1, 1_000_000.0, tradable_on_bingx=True, tradable_on_bingx_live=True,
            is_active=True, updated_at_ms=t0,
        )
        def _ticker(sym: str, vol: float, ts: int) -> TickerSnapshot:
            return TickerSnapshot(
                symbol=sym,
                ts_ms=ts,
                last_price=100.0,
                mark_price=100.0,
                index_price=100.0,
                funding_rate=0.0,
                next_funding_ts=ts + 3_600_000,
                volume_24h_usdt=vol,
                price_change_pct_24h=0.0,
                ts_ticker_ms=ts,
                ts_mark_ms=ts,
            )

        svc._latest_tickers["LOW/USDT:USDT"] = _ticker(
            "LOW/USDT:USDT", 1_000_000.0, t0 + 40 * step - 1
        )
        svc._batch.prepare(svc._writer, svc._analysis, last_c)
        pw, _aw = svc._evaluate_single_bar_sync(last_c, t0 + 40 * step - 1)
        assert pw == 0
        count_row = svc._writer.fetchone("SELECT COUNT(*) FROM trade_plans")
        assert count_row is not None and count_row[0] == 0
        assert svc._batch.traces[-1].verdict == "REJECTED"
        assert "LOW_VOLUME" in svc._batch.traces[-1].reasons_json

        # 2. NOT_ON_BINGX
        svc._inst_map["LOW/USDT:USDT"] = Instrument(
            "LOW/USDT:USDT", "LOWUSDT", "LOW", "USDT", 0.01, 0.1, 0.1, 5.0,
            2, 1, 50_000_000.0, tradable_on_bingx=False, tradable_on_bingx_live=False,
            is_active=True, updated_at_ms=t0,
        )
        svc._batch = CloseBatch()
        svc._batch.prepare(svc._writer, svc._analysis, last_c)
        pw, _aw = svc._evaluate_single_bar_sync(last_c, t0 + 40 * step - 1)
        assert pw == 0
        assert "NOT_ON_BINGX" in svc._batch.traces[-1].reasons_json

        # 3. MONITORING_TAG
        mon_c = Candle(
            "BB/USDT:USDT", "15m", t0 + 39 * step, t0 + 40 * step - 1,
            100.0, 101.0, 99.0, 100.0, 10.0, 1000.0, 500.0, 5,
        )
        with svc._writer.transaction() as conn:
            conn.executemany(
                """INSERT INTO candles (
                    symbol, tf, open_ts, close_ts, open, high, low, close,
                    volume, quote_volume, taker_buy_quote_volume, trades_count
                ) VALUES ('BB/USDT:USDT', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                [r[1:] for r in rows],
            )
        svc._inst_map["BB/USDT:USDT"] = Instrument(
            "BB/USDT:USDT", "BBUSDT", "BB", "USDT", 0.01, 0.1, 0.1, 5.0,
            2, 1, 50_000_000.0, tradable_on_bingx=True, tradable_on_bingx_live=True,
            is_active=True, updated_at_ms=t0,
        )
        svc._latest_tickers["BB/USDT:USDT"] = _ticker(
            "BB/USDT:USDT", 50_000_000.0, t0 + 40 * step - 1
        )
        svc._batch = CloseBatch()
        svc._batch.prepare(svc._writer, svc._analysis, mon_c)
        pw, _aw = svc._evaluate_single_bar_sync(mon_c, t0 + 40 * step - 1)
        assert pw == 0
        assert "MONITORING_TAG" in svc._batch.traces[-1].reasons_json
    finally:
        svc._writer.close()


def test_r46_stop_risk_blocks_widening_and_allows_tightening(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "exec.db") as writer:
        ensure_execution_schema(writer)
        now_ms = 1_700_000_000_000
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, plan_id, symbol, side, order_type,
                    owner, role, reduce_only, position_side, status, price, amount, filled,
                    sl_price, confirmed_money_risk, created_at_ms, updated_at_ms
                ) VALUES (
                    'coid_r46', 'acct', 'LIVE', 'p_r46', 'BTC/USDT:USDT', 'BUY', 'LIMIT',
                    'BOT', 'ENTRY', 0, 'BOTH', 'FILLED', 100.0, 2.0, 2.0,
                    95.0, '10.0', ?, ?
                )""",
                (now_ms, now_ms),
            )
        scope = ("acct", "LIVE", "BTC/USDT:USDT", "BOTH", "p_r46")
        guard = StopRisk(
            writer=writer,
            scope=scope,
            entry=100.0,
            qty=2.0,
            sign=1,
            ceiling=Decimal("10.0"),
        )
        # Widening SL (95 -> 90) increases money risk ($20 > $10) -> R-46 ValueError
        assert guard.money(90.0) == Decimal("20.0")
        with pytest.raises(ValueError, match="R-46"):
            guard.confirm(90.0)
        # Tightening SL (95 -> 97) reduces money risk ($6 <= $10) -> allowed and lowers ceiling
        guard.confirm(97.0)
        assert guard.ceiling == Decimal("6.0")
        # Now reverting back to 95 ($10 > $6) is blocked!
        with pytest.raises(ValueError, match="R-46"):
            guard.confirm(95.0)
        # Proportional qty reduction (qty=0.5, SL=88 -> $6 <= $6) is allowed!
        guard_reduced = StopRisk(
            writer=writer,
            scope=scope,
            entry=100.0,
            qty=0.5,
            sign=1,
            ceiling=Decimal("6.0"),
        )
        guard_reduced.confirm(88.0)
        assert guard_reduced.ceiling == Decimal("6.0")
