from pathlib import Path

from pt_platform.collector.backfill import recent_gap_windows
from pt_platform.core.types import TF_MS
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL


def test_backfill_detects_interior_hole_even_with_current_tail(tmp_path: Path) -> None:
    day = TF_MS["1d"]
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        with db.transaction() as c:
            c.executemany(
                "INSERT INTO candles VALUES ('X','1d',?,?,1,1,1,1,1,1,1,1)",
                [(0, day - 1), (2 * day, 3 * day - 1)],
            )
        assert recent_gap_windows(db, ["1d"], 3 * day) == {("X", "1d"): 2}


def test_long_range_excludes_the_exit_and_rejects_trends() -> None:
    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
    from tests.test_structures import BASE, BREAK, bars

    b = bars([*BASE, *BASE, *BASE, *BASE, BREAK])
    assert not compute_liquidity_detector(b.slice_prefix(80), tf="1d").zones
    result = compute_liquidity_detector(b, tf="1d")
    assert any(z.start_idx == 0 and z.end_idx == 79 and z.confirmed_idx == 80 for z in result.zones)
    trend = bars([(i, i + 2, i - 1, i + 1) for i in range(100, 181)])
    assert not compute_liquidity_detector(trend, tf="4h").zones


def test_map_exhaustion_and_status_priority() -> None:
    from dataclasses import replace

    from pt_platform.delivery.decision_trace import decision_label
    from pt_platform.delivery.schemas import LiveSignalDto
    from pt_platform.strategies.higher_timeframes import Context, Frame
    from tests.test_strategies_v2 import _context

    z = _context().frames[0].zones[0]
    ctx = Context(
        (
            Frame("1d", 0, (z, replace(z, poc=100.01, state="CHOPPED"), replace(z, poc=97))),
            Frame("1w", 0, (replace(z, poc=110),)),
        )
    )
    assert ctx.level_map(100)["above"]["price"] == z.poc
    assert ctx.level_map(100)["below"]["price"] == 97
    assert "above" not in ctx.level_map(120)
    m = {"peak_dump_code": -2, "outer_break": 1}
    assert decision_label("WATCH", None, m) == "Перегрев пампа · ждать проторговку или слом"
    assert decision_label("WATCH", None, {"peak_dump_code": -2}) == "Наблюдение"
    for status, expected in (
        ("ACTIVE", "Позиция в работе"),
        ("HIT_SL", "Закрыт по SL -1.0R"),
        ("PENDING", "План ожидает входа"),
        ("CANCELLED_BEFORE_FILL", "Отменён до входа"),
    ):
        plan = LiveSignalDto.model_construct(outcome_status=status, outcome_r=-1.0)
        assert decision_label("PLAN_FORMED", plan, m) == expected


def test_registry_and_all_rejections_even_after_success() -> None:
    from dataclasses import replace

    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
    from pt_platform.strategies.common import RejectionFunnel
    from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed
    from tests.test_strategies_v2 import _context, _make_base_breakout_and_retest

    b = _make_base_breakout_and_retest().slice_prefix(31)
    liq = compute_liquidity_detector(b)
    zone = liq.zones[0]
    zones = (zone, *(replace(zone, zone_id=str(i), poc=99.9, bottom=60) for i in range(2)))
    for used in (False, True):
        funnel = RejectionFunnel()
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf="1h",
            ohlcv=b,
            volume_24h_usdt=1,
            now_ms=99,
            context=_context(),
            precomputed_liq=replace(liq, zones=zones),
            funnel=funnel,
            registered={(zone.zone_id, "LONG"): ("existing", "PENDING", 100.0)} if used else {},
        )
        assert funnel.counts == ({} if used else {"STOP_TOO_WIDE": 2})
        if used:
            assert not result.plan and result.linked_plan_id == "existing"
        else:
            assert (
                result.plan
                and b.close_ts is not None
                and result.plan.created_at_ms == b.close_ts[-1]
            )


def test_daily_rsi_keeps_unbroken_support_and_peak_order() -> None:
    import numpy as np

    from pt_platform.indicators.divergences import rsi_trendline, rsi_trendline_last
    from pt_platform.indicators.peak_dump import compute_peak_dump
    from tests.test_structures import BASE, BREAK, bars

    r = np.array(
        [50.0] * 18
        + [
            26.7,
            35,
            38,
            39,
            35,
            34,
            28.7,
            29,
            33,
            35,
            30.6,
            34,
            36,
            39,
            38,
            45,
            49,
            48,
            42,
            45,
            39,
            35.26,
            43,
            37,
            40,
            48,
            43,
            42,
            41.79,
            46,
            45,
            47,
            50,
            48,
            55,
            55,
            56,
            51.84,
        ]
    )
    events = rsi_trendline(r, r, "1d")
    assert events[-1].touches == 3
    for i in range(30, len(r)):
        assert rsi_trendline_last(r[: i + 1], r[: i + 1], "1d") == events[i]
    for data in (bars(BASE * 4), bars([*BASE, *BASE, BREAK, (103, 155, 103, 145)])):
        peak = compute_peak_dump(data)
        assert (
            peak.threshold_star_high
            > peak.overheat_zone
            > peak.interest_zone
            > peak.threshold_star_low
        )


def test_execution_accepts_unlimited_profile() -> None:
    from dataclasses import replace

    from pt_platform.execution.entry_policy import profile_rejection
    from tests.test_profile_execution import _plan, _risk

    p = replace(_plan(), expires_at_ms=0)
    assert not profile_rejection(p) and _risk(p).approved


def test_btc_hourly_december_exits() -> None:
    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
    from tests.test_structures import bars

    # Binance USD-M BTC, last open 2026-12-18 12:00 UTC
    rows_dec18 = [
        (45086.7, 45327.6, 45050.0, 45201.7),
        (45201.8, 45277.4, 44804.6, 44882.3),
        (44882.2, 45162.8, 44783.9, 44943.3),
        (44943.2, 45678.0, 44905.4, 45408.4),
        (45408.4, 45850.0, 45408.3, 45739.1),
        (45739.1, 45928.0, 45513.3, 45587.2),
        (45587.2, 45613.6, 45430.8, 45533.1),
        (45533.1, 46256.6, 45135.2, 45990.2),
        (45990.2, 46293.6, 45054.3, 45515.0),
        (45515.0, 45880.0, 45451.3, 45753.3),
        (45753.4, 46388.0, 45739.4, 46257.8),
        (46257.8, 46483.2, 46041.2, 46181.2),
        (46181.2, 46260.7, 45833.3, 45868.1),
        (45868.0, 46198.5, 45758.5, 46087.6),
        (46087.6, 46217.7, 45818.0, 45971.5),
        (45971.4, 45976.3, 45537.7, 45716.2),
        (45716.2, 45725.5, 44488.0, 44820.2),
        (44820.2, 45448.1, 44798.0, 45259.9),
        (45259.9, 45522.4, 45140.7, 45227.6),
        (45227.5, 45248.0, 44316.0, 44525.6),
        (44525.6, 44831.0, 44421.4, 44719.2),
        (44719.1, 44825.9, 44466.0, 44623.3),
        (44623.3, 44870.7, 44490.0, 44807.9),
        (44807.9, 45083.8, 44714.6, 44828.3),
        (44828.2, 44913.6, 44730.0, 44806.7),
        (44806.7, 44902.2, 44573.6, 44693.7),
        (44693.6, 44752.8, 44350.5, 44397.5),
        (44397.5, 44679.0, 44160.4, 44596.4),
        (44596.5, 44695.4, 44418.2, 44520.0),
        (44519.9, 44577.8, 44270.0, 44304.6),
    ]
    # PT-CANON-01: raw 3-touch Dec 18 body range must NOT confirm an ACTIVE_POC zone.
    zones_3t = compute_liquidity_detector(bars(rows_dec18), tf="1h").zones
    assert not any(z.confirmed_idx == 29 and z.touches < 4 for z in zones_3t)
    # 4-touch compact hourly variant (bar 28 upper edge, bar 29 clears VA) DOES confirm.
    rows_4t = list(rows_dec18)
    rows_4t[28] = (44596.5, 44810.0, 44418.2, 44790.0)
    rows_4t[29] = (44519.9, 44577.8, 44240.0, 44260.0)
    zones = compute_liquidity_detector(bars(rows_4t), tf="1h").zones
    assert any(z.confirmed_idx == 29 and z.touches >= 4 and 44300 < z.poc < 44900 for z in zones)
    # Binance USD-M BTC, last open 2026-12-21 17:00 UTC
    data = bars(
        [
            (46700.7, 46982.6, 46662.4, 46850.6),
            (46850.7, 46935.0, 46804.0, 46852.7),
            (46852.7, 46939.4, 46565.8, 46568.2),
            (46568.2, 46700.0, 46136.5, 46378.1),
            (46378.1, 46485.9, 45677.2, 45957.8),
            (45957.6, 46450.0, 45943.2, 46418.3),
            (46418.3, 46447.0, 45894.3, 45968.2),
            (45968.2, 46112.7, 45747.2, 46065.9),
            (46065.8, 46205.1, 45500.0, 45625.0),
            (45624.9, 45811.4, 45510.0, 45558.5),
            (45558.5, 45705.9, 45358.5, 45664.7),
            (45664.3, 45818.8, 45512.5, 45752.1),
            (45752.2, 46038.0, 45651.5, 45842.1),
            (45842.1, 46066.0, 45788.1, 45957.3),
            (45957.4, 45960.6, 45233.0, 45276.9),
            (45277.0, 45458.4, 45252.5, 45322.1),
            (45322.1, 45353.7, 45066.2, 45101.1),
            (45101.0, 45260.5, 44858.0, 45140.2),
            (45140.1, 45156.6, 44942.5, 45040.5),
            (45040.5, 45165.5, 44900.1, 45138.1),
            (45138.1, 45342.3, 44627.0, 45051.0),
            (45051.1, 45299.2, 44920.8, 45162.0),
            (45162.0, 45470.0, 44940.2, 45228.7),
            (45228.6, 45254.0, 44806.6, 44852.0),
        ]
    )
    zones = compute_liquidity_detector(data, tf="1h").zones
    assert any(z.confirmed_idx == 23 and 45055 < z.poc < 45141 for z in zones)


def test_registry_unique_across_later_bar_and_restart(tmp_path: Path) -> None:
    import sqlite3

    import pytest

    from pt_platform.storage.market_store import registered_zones

    path = tmp_path / "market.db"
    sql = """INSERT INTO trade_plans VALUES (
           ?,'X','15m','profile_strategy',?,'LONG','POST_ONLY',100,98,106,
           ?,0,1,'base','{"zone_id":"same"}')"""
    with DBWriter(path) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        writer.execute(sql, ("first", 0, 899999))
    with DBWriter(path) as writer:
        assert registered_zones(writer, "X", "15m")[("same", "LONG")][0] == "first"
        with pytest.raises(sqlite3.IntegrityError):
            writer.execute(sql, ("later", 900000, 1799999))
        writer.execute("DROP INDEX idx_profile_zone")  # Historical duplicate before uniqueness
        writer.execute(sql, ("later", 900000, 1799999))
        assert registered_zones(writer, "X", "15m")[("same", "LONG")][0] == "later"


def test_skew_is_signed_and_measured_at_receipt(monkeypatch) -> None:
    from pt_platform.collector.binance_ws import BinanceMarketWS

    ws = object.__new__(BinanceMarketWS)
    ws._last_exchange_event_ms = 0
    monkeypatch.setattr("pt_platform.collector.binance_ws.time.time", lambda: 10)
    ws._dispatch_event({"E": 10200})
    assert ws.clock_skew_ms == -200
    ws._dispatch_event({"E": 9800})
    assert ws.clock_skew_ms == -200


def test_daily_retained_trendline_breaks_on_close() -> None:
    import numpy as np

    from pt_platform.indicators.divergences import rsi_trendline_last

    support = np.full(51, 60.0)
    support[[15, 23, 31, 41]] = [30, 34, 38, 50]
    support[-1] = 44
    for values, side in ((support, "DOWN"), (100 - support, "UP")):
        previous = rsi_trendline_last(values[:-1], values[:-1], "1d")
        assert previous.touches == 3 and previous.event == "NONE"
        event = rsi_trendline_last(values, values, "1d")
        assert event.event == f"RSI_TRENDLINE_BREAK_{side}" and event.touches == 3
        assert event.line_value == (47.5 if side == "DOWN" else 52.5)
        assert rsi_trendline_last(values, np.ones_like(values), "1d").event == "SIDEWAYS"
