"""Unit tests for Stage 7: strategies, Pre-Trade Risk Gate, OMS persistence, and BingX VST."""

from __future__ import annotations

from pathlib import Path

import ccxt
import numpy as np

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import TF_MS, OrderState, OrderStatus, TradePlan
from pt_platform.execution.bingx_gateway import (
    BingXGateway,
    GatewayErrorKind,
    classify_ccxt_error,
)
from pt_platform.execution.fifo import reconstruct_trades_pnl_from_fills
from pt_platform.execution.oms import (
    OrderManagementSystem,
    make_client_order_id,
)
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import list_expired_bot_entries, record_fill
from pt_platform.storage.schemas import EXECUTION_SCHEMA_SQL
from pt_platform.strategies.common import (
    StrategyCooldownTracker,
    StrategyPolicy,
    check_stop_and_net_rr,
    is_direction_allowed,
)
from pt_platform.strategies.peak_dump_strategy import evaluate_peak_dump_strategy
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy


def _make_plan(
    *,
    direction: str = "LONG",
    entry_mode: str = "POST_ONLY",
    entry_price: float = 100.0,
    sl_price: float = 97.0,
    tp_price: float = 107.0,
) -> TradePlan:
    return TradePlan(
        plan_id=TradePlan.make_plan_id(
            symbol="BTC/USDT:USDT",
            tf="15m",
            strategy="profile_strategy",
            strategy_bar_ts=1_700_000_000_000,
            direction="LONG" if direction == "LONG" else "SHORT",
        ),
        symbol="BTC/USDT:USDT",
        tf="15m",
        strategy="profile_strategy",
        strategy_bar_ts=1_700_000_000_000,
        direction="LONG" if direction == "LONG" else "SHORT",
        entry_mode="POST_ONLY" if entry_mode == "POST_ONLY" else "MARKET",
        entry_price=entry_price,
        sl_price=sl_price,
        tp_price=tp_price,
        created_at_ms=1_700_000_001_000,
        expires_at_ms=1_700_000_901_000,
        risk_scale=1.0,
        reason="test",
    )


def test_strategy_short_asymmetry_stop_ceiling_and_cooldown() -> None:
    policy = StrategyPolicy(min_short_volume_24h_usdt=25_000_000.0, max_stop_pct=0.07)

    # Low-liquidity coin: LONG allowed, SHORT blocked
    assert is_direction_allowed(direction="LONG", volume_24h_usdt=5_000_000.0, policy=policy)
    assert not is_direction_allowed(direction="SHORT", volume_24h_usdt=5_000_000.0, policy=policy)
    assert is_direction_allowed(direction="SHORT", volume_24h_usdt=50_000_000.0, policy=policy)

    # Hard stop ceiling (> 7%) rejected
    ok_wide, stop_pct, _ = check_stop_and_net_rr(
        direction="LONG",
        entry_price=100.0,
        sl_price=91.0,
        tp_price=125.0,
        is_maker=True,
        policy=policy,
    )
    assert ok_wide is False
    assert stop_pct > 0.07

    # Valid stop & net R:R
    ok_good, _, net_rr = check_stop_and_net_rr(
        direction="LONG",
        entry_price=100.0,
        sl_price=97.0,
        tp_price=106.0,
        is_maker=True,
        policy=policy,
    )
    assert ok_good is True
    assert net_rr >= 1.5

    cd = StrategyCooldownTracker(default_cooldown_ms=3_600_000)
    assert cd.is_allowed(symbol="BTC/USDT:USDT", strategy="s1", direction="LONG", now_ms=1_000_000)
    cd.record(symbol="BTC/USDT:USDT", strategy="s1", direction="LONG", ts_ms=1_000_000)
    assert not cd.is_allowed(
        symbol="BTC/USDT:USDT", strategy="s1", direction="LONG", now_ms=2_000_000
    )
    assert cd.is_allowed(symbol="BTC/USDT:USDT", strategy="s1", direction="SHORT", now_ms=2_000_000)


def test_profile_and_peak_dump_strategies_signal_rules() -> None:
    # 1. Profile strategy on 15m with fresh BULL base and reaction
    n = 50
    tf_ms = TF_MS["15m"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    o = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 100.5, dtype=np.float64)
    lo = np.full(n, 99.5, dtype=np.float64)
    c = np.full(n, 100.1, dtype=np.float64)
    v = np.full(n, 1000.0, dtype=np.float64)
    for idx in (20, 22, 25, 27):
        h[idx] = 100.7
    for idx in (21, 24, 26, 28):
        lo[idx] = 99.3
    o[30], h[30], lo[30], c[30], v[30] = 100.3, 105.0, 100.2, 104.7, 5000.0
    # Gentle pullback from 105 -> 101.8 so no flat secondary BEAR base forms on top
    for idx in range(31, n - 1):
        step = (idx - 31) * 0.16
        o[idx] = 104.8 - step
        c[idx] = 104.6 - step
        h[idx] = o[idx] + 0.4
        lo[idx] = c[idx] - 0.4
    # Last bar (n-1) approaches fresh ACTIVE base [99.3..100.7] without mitigating it
    o[-1], h[-1], lo[-1], c[-1] = 101.4, 101.8, 100.9, 101.5

    ohlcv = OHLCVArrays(
        open_ts=open_ts,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=v,
        quote_volume=v * c,
        taker_buy_quote_volume=v * c * 0.55,
    )
    # 1D must be ignored by profile strategy (futures only on 15m/1h/4h)
    assert (
        evaluate_profile_strategy(
            symbol="BTC/USDT:USDT",
            tf="1d",
            ohlcv=ohlcv,
            volume_24h_usdt=100_000_000.0,
            now_ms=1_700_100_000_000,
        )
        is None
    )
    from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed

    watch = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT", tf="15m", ohlcv=ohlcv,
        volume_24h_usdt=100_000_000.0, now_ms=1_700_100_000_000,
    )
    assert watch.plan is None and watch.setup_class == "WATCH_REACTION"
    # The declining channel requires an actual first-touch reaction before entry.
    lo[-1] = 100.6
    plan = evaluate_profile_strategy(
        symbol="BTC/USDT:USDT",
        tf="15m",
        ohlcv=ohlcv,
        volume_24h_usdt=100_000_000.0,
        now_ms=1_700_100_000_000,
    )
    assert plan is not None
    assert plan.direction == "LONG"
    assert plan.sl_price < plan.entry_price < plan.tp_price

    # 2. Peak & Dump strategy ignores 1h and skips abnormally wide candles (>= 2.0 ATR)
    assert (
        evaluate_peak_dump_strategy(
            symbol="BTC/USDT:USDT",
            tf="1h",
            ohlcv=ohlcv,
            volume_24h_usdt=100_000_000.0,
            now_ms=1_700_100_000_000,
        )
        is None
    )


def test_pre_trade_risk_gate_rules() -> None:
    cfg = ExecutionConfig(
        risk_usdt=25.0,
        risk_pct=0.01,
        max_open_positions=3,
        max_exposure_usdt=1000.0,
        max_stop_pct=0.07,
        kill_switch=False,
    )
    plan = _make_plan(direction="LONG", entry_mode="POST_ONLY", entry_price=100.0, sl_price=97.0)

    # 1. Valid maker plan when BingX ask=100.5 > entry=100.0
    ok = evaluate_pre_trade_risk(
        plan=plan,
        tradable_on_bingx=True,
        quote=BingXQuote(bid=100.4, ask=100.5, mark=100.45),
        free_balance_usdt=3000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=cfg,
    )
    assert ok.approved is True
    assert ok.amount > 0.0

    # 2. LIMIT / POST_ONLY entry already crossed ask on BingX -> rejected
    crossed = evaluate_pre_trade_risk(
        plan=plan,
        tradable_on_bingx=True,
        quote=BingXQuote(bid=99.8, ask=99.9, mark=99.85),
        free_balance_usdt=3000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=cfg,
    )
    assert crossed.approved is False
    assert crossed.reason == "LIMIT_ENTRY_ALREADY_CROSSED_ASK"

    # 3. Kill switch blocks all entries
    killed = evaluate_pre_trade_risk(
        plan=plan,
        tradable_on_bingx=True,
        quote=BingXQuote(bid=100.4, ask=100.5, mark=100.45),
        free_balance_usdt=3000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=ExecutionConfig(kill_switch=True),
    )
    assert killed.approved is False
    assert killed.reason == "KILL_SWITCH_ACTIVE"


def test_oms_persistence_ws_updates_and_gateway_error_classification(tmp_path: Path) -> None:
    assert classify_ccxt_error(ccxt.AuthenticationError("bad key")) == GatewayErrorKind.AUTH_P0
    assert classify_ccxt_error(ccxt.RequestTimeout("timeout")) == GatewayErrorKind.IN_FLIGHT
    assert classify_ccxt_error(ccxt.RateLimitExceeded("429")) == GatewayErrorKind.RATE_LIMIT
    assert classify_ccxt_error(ccxt.InvalidOrder("bad qty")) == GatewayErrorKind.REJECT

    gw = BingXGateway(ExecutionConfig(vst_sandbox=True))
    with DBWriter(tmp_path / "execution.db") as writer:
        writer.init_schema(EXECUTION_SCHEMA_SQL)
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        coid = make_client_order_id("plan1234567890abcdef", "entry")
        oms.persist_queued_order(
            OrderState(
                client_order_id=coid,
                exchange_order_id=None,
                plan_id="plan1234567890abcdef",
                symbol="BTC/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.QUEUED,
                price=100.0,
                amount=1.0,
                filled=0.0,
                avg_price=None,
                sl_price=97.0,
                tp_price=107.0,
                created_at_ms=1_700_000_000_000,
                updated_at_ms=1_700_000_000_000,
                owner="BOT",
                role="ENTRY",
                expires_at_ms=1_700_000_600_000,
            )
        )
        # Late WS fill triggers protection check and cannot be rolled back by stale update
        triggers = oms.handle_ws_orders(
            [
                {
                    "clientOrderId": coid,
                    "id": "998877",
                    "symbol": "BTC/USDT:USDT",
                    "side": "buy",
                    "type": "limit",
                    "status": "closed",
                    "price": 100.0,
                    "amount": 1.0,
                    "filled": 1.0,
                    "average": 100.0,
                }
            ]
        )
        assert len(triggers) == 1
        assert triggers[0][0] == "BTC/USDT:USDT"
        assert triggers[0][2] == 1.0

        # Stale REST/WS response must NOT downgrade FILLED or decrease filled
        oms.handle_ws_orders(
            [
                {
                    "clientOrderId": coid,
                    "id": "998877",
                    "symbol": "BTC/USDT:USDT",
                    "side": "buy",
                    "type": "limit",
                    "status": "open",
                    "price": 100.0,
                    "amount": 1.0,
                    "filled": 0.2,
                }
            ]
        )
        row = writer.fetchone(
            "SELECT status, exchange_order_id, filled FROM orders WHERE client_order_id = ?;",
            (coid,),
        )
        assert row is not None
        assert row["status"] == "FILLED"
        assert row["exchange_order_id"] == "998877"
        assert float(row["filled"]) == 1.0

        # P0-3: Auto-cancel selects strictly expired BOT ENTRY orders, never SL/TP/EXTERNAL
        oms.persist_queued_order(
            OrderState(
                client_order_id="pt_exp_entry",
                exchange_order_id="ex1",
                plan_id="p_exp",
                symbol="ETH/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.WORKING,
                price=2000.0,
                amount=0.5,
                filled=0.0,
                avg_price=None,
                sl_price=1950.0,
                tp_price=2150.0,
                created_at_ms=1_700_000_000_000,
                updated_at_ms=1_700_000_000_000,
                owner="BOT",
                role="ENTRY",
                reduce_only=False,
                expires_at_ms=1_700_000_500_000,
            )
        )
        oms.persist_queued_order(
            OrderState(
                client_order_id="pt_sl_prot",
                exchange_order_id="ex2",
                plan_id="p_exp",
                symbol="ETH/USDT:USDT",
                side="SELL",
                order_type="STOP_MARKET",
                status=OrderStatus.WORKING,
                price=None,
                amount=0.5,
                filled=0.0,
                avg_price=None,
                sl_price=1950.0,
                tp_price=None,
                created_at_ms=1_700_000_000_000,
                updated_at_ms=1_700_000_000_000,
                owner="BOT",
                role="SL",
                reduce_only=True,
                expires_at_ms=1_700_000_500_000,
            )
        )
        oms.persist_queued_order(
            OrderState(
                client_order_id="manual_ext_1",
                exchange_order_id="ex3",
                plan_id=None,
                symbol="ETH/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.WORKING,
                price=1990.0,
                amount=1.0,
                filled=0.0,
                avg_price=None,
                sl_price=None,
                tp_price=None,
                created_at_ms=1_700_000_000_000,
                updated_at_ms=1_700_000_000_000,
                owner="EXTERNAL",
                role="ENTRY",
                reduce_only=False,
                expires_at_ms=1_700_000_500_000,
            )
        )
        expired = list_expired_bot_entries(
            writer, now_ms=1_700_000_600_000, account_id=gw.account_id, mode=gw.mode_label
        )
        assert [e[0] for e in expired] == ["pt_exp_entry"]

        # P0-4: WS position with markPrice=None preserves NULL (not 0.0)
        oms.handle_ws_positions(
            [
                {
                    "symbol": "BTC/USDT:USDT",
                    "side": "long",
                    "contracts": 1.0,
                    "entryPrice": 100.0,
                    "markPrice": None,
                    "unrealizedPnl": 1.0,
                    "leverage": 10.0,
                }
            ]
        )
        pos_row = writer.fetchone(
            "SELECT amount, mark_price, unrealized_pnl FROM positions WHERE symbol = ?;",
            ("BTC/USDT:USDT",),
        )
        assert pos_row is not None
        assert float(pos_row["amount"]) == 1.0
        assert pos_row["mark_price"] is None

        # Closing position returns symbol for fill sync (no fake markPrice PnL)
        closed_syms = oms.handle_ws_positions(
            [
                {
                    "symbol": "BTC/USDT:USDT",
                    "side": "long",
                    "contracts": 0.0,
                    "entryPrice": 100.0,
                    "markPrice": 105.0,
                    "unrealizedPnl": 0.0,
                }
            ]
        )
        assert closed_syms == ["BTC/USDT:USDT"]

        # P0-5: Honest fill-based FIFO PnL reconstruction with real fees and plan_id
        record_fill(
            writer,
            fill_id="f1",
            account_id=gw.account_id,
            mode=gw.mode_label,
            client_order_id=coid,
            exchange_order_id="998877",
            symbol="BTC/USDT:USDT",
            side="BUY",
            price=100.0,
            amount=1.0,
            fee=0.04,
            fee_currency="USDT",
            ts_ms=1_700_000_010_000,
        )
        record_fill(
            writer,
            fill_id="f2",
            account_id=gw.account_id,
            mode=gw.mode_label,
            client_order_id=None,
            exchange_order_id="998899",
            symbol="BTC/USDT:USDT",
            side="SELL",
            price=105.0,
            amount=1.0,
            fee=0.06,
            fee_currency="USDT",
            ts_ms=1_700_000_050_000,
        )
        written_pnl = reconstruct_trades_pnl_from_fills(
            writer, "BTC/USDT:USDT", account_id=gw.account_id, mode=gw.mode_label
        )
        assert written_pnl == 1
        pnl_row = writer.fetchone(
            "SELECT plan_id, gross_pnl, fee_total, net_pnl, opened_at_ms "
            "FROM trades_pnl WHERE symbol = ?;",
            ("BTC/USDT:USDT",),
        )
        assert pnl_row is not None
        assert pnl_row["plan_id"] == "plan1234567890abcdef"
        assert float(pnl_row["gross_pnl"]) == 5.0
        assert abs(float(pnl_row["fee_total"]) - 0.10) < 1e-9
        assert abs(float(pnl_row["net_pnl"]) - 4.90) < 1e-9
        assert int(pnl_row["opened_at_ms"]) == 1_700_000_010_000
