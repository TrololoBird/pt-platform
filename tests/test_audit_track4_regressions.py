"""Track 4 Red-Team regression tests: indicators, Telegram cursors, chart PNG, and delivery."""

from __future__ import annotations

import asyncio
import logging
import time
from concurrent.futures.process import BrokenProcessPool
from pathlib import Path
from typing import Any

import aiohttp
import numpy as np
import pytest

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.delivery.chart_png import (
    AsyncChartRenderer,
    ChartRenderRequest,
    render_chart_png_sync,
)
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.service import (
    _drain_market_alerts,
    _drain_oms_p0_events,
    _expire_terminal_signal,
)
from pt_platform.delivery.telegram import PRIORITY_P0, TelegramConfig, TelegramDispatcher
from pt_platform.indicators.common import OHLCVArrays, rsi_wilder
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.divergences import compute_divergences, rsi_trendline
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import (
    EXECUTION_SCHEMA_SQL,
    MARKET_SCHEMA_SQL,
    migrate_execution_schema,
    migrate_market_schema,
)


def _ohlcv(
    n: int,
    *,
    base: float = 100.0,
    amp: float = 2.0,
    flat: bool = False,
) -> OHLCVArrays:
    t = np.arange(n, dtype=np.float64)
    ts = np.arange(n, dtype=np.int64) * 3_600_000
    if flat:
        close = np.full(n, base, dtype=np.float64)
        high = close.copy()
        low = close.copy()
        open_ = close.copy()
    else:
        wave = np.sin(t * 0.45) * amp + np.cos(t * 0.17) * (amp * 0.6)
        close = base + wave
        open_ = np.r_[base, close[:-1]]
        high = np.maximum(open_, close) + amp * 0.35
        low = np.minimum(open_, close) - amp * 0.35
    vol = np.full(n, 1.0 if base > 1e100 else 1_000.0, dtype=np.float64)
    qvol = vol * np.maximum(close, 1e-30) if base <= 1e100 else vol.copy()
    tb = qvol * 0.55
    return OHLCVArrays(
        open_ts=ts,
        close_ts=ts + 3_599_999,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=vol,
        quote_volume=qvol,
        taker_buy_quote_volume=tb,
    )


def test_indicators_micro_price_flat_nan_and_overflow_under_errstate() -> None:
    micro = _ohlcv(120, base=1e-9, amp=5e-11)
    flat_micro = _ohlcv(60, base=1e-9, flat=True)
    nan_ohlcv = _ohlcv(80, base=100.0, amp=3.0)
    nan_q = nan_ohlcv.quote_volume.copy()
    nan_v = nan_ohlcv.volume.copy()
    nan_h = nan_ohlcv.high.copy()
    nan_c = nan_ohlcv.close.copy()
    nan_q[20:25] = np.nan
    nan_v[30:35] = np.nan
    nan_h[40] = np.nan
    nan_c[50] = np.nan
    nan_arr = OHLCVArrays(
        open_ts=nan_ohlcv.open_ts,
        close_ts=nan_ohlcv.close_ts,
        open=nan_ohlcv.open,
        high=nan_h,
        low=nan_ohlcv.low,
        close=nan_c,
        volume=nan_v,
        quote_volume=nan_q,
        taker_buy_quote_volume=nan_ohlcv.taker_buy_quote_volume,
    )
    huge = _ohlcv(80, base=1e305, amp=1e303)

    with np.errstate(divide="raise", invalid="raise", over="raise"):
        # Micro-price 1e-9 must produce real bands/scores, not 1e-12 blackout
        hm_m = compute_liq_heatmap(micro)
        hm_base = compute_liq_heatmap(_ohlcv(120, base=100.0, amp=5.0))
        assert len(hm_m.bands) == len(hm_base.bands) > 0
        assert all(np.isfinite(b.intensity) and b.price_low < 1e-8 for b in hm_m.bands)

        nc_m = compute_neon_channel(micro)
        assert np.all(np.isfinite(nc_m.upper_outer)) and np.all(nc_m.lower_outer > 0.0)

        dz_m = compute_disbalance_zones(micro)
        assert np.all(np.isfinite(dz_m.score)) and float(np.max(np.abs(dz_m.score))) > 1.0

        pd_m = compute_peak_dump(micro)
        assert np.all(np.isfinite(pd_m.z_dev)) and pd_m.threshold_star_high > 0.0
        assert pd_m.interest_zone >= 0.0 and pd_m.threshold_star_low >= 0.0

        rv_m = compute_reversal_zones(micro)
        assert np.all(np.isfinite(rv_m.macro_floor))
        assert float(np.max(rv_m.macro_floor)) < 1e-8

        div_m = compute_divergences(micro)
        assert all(np.isfinite(s.strength) for s in div_m.signals)

        # Flat candles remain neutral
        assert compute_neon_channel(flat_micro).status == "Цена внутри канала"
        assert compute_reversal_zones(flat_micro).regime == "NEUTRAL"
        assert compute_liq_heatmap(flat_micro).bands == ()

        # NaN inputs never leak NaN strength/intensity/score or break signals
        div_n = compute_divergences(nan_arr)
        assert all(np.isfinite(s.strength) for s in div_n.signals)
        tl = rsi_trendline(rsi_wilder(nan_arr.close, period=14), nan_arr.close, "1h")
        assert all(not ev.event.startswith("RSI_TRENDLINE_BREAK_") for ev in tl[48:55])

        hm_n = compute_liq_heatmap(nan_arr)
        assert all(np.isfinite(b.intensity) for b in hm_n.bands)
        assert np.all(np.isfinite(compute_disbalance_zones(nan_arr).score))
        assert np.all(np.isfinite(compute_peak_dump(nan_arr).z_dev))
        assert np.all(np.isfinite(compute_reversal_zones(nan_arr).capitulation_index))

        # Extreme 1e305 mid must not overflow
        nc_huge = compute_neon_channel(huge)
        assert np.all(np.isfinite(nc_huge.upper_outer))


def test_telegram_cursor_resets_after_db_wipe_and_fresh_oms_p0(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    now_ms = int(time.time() * 1000)
    with DBWriter(dbs.market_db) as mw:
        mw.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        for i in range(1, 6):
            mw.execute(
                """INSERT INTO alerts (alert_id, symbol, tf, module, severity, title, body,
                   payload_json, bar_ts, expires_at_ms, created_at_ms)
                   VALUES (?, 'BTC/USDT:USDT', '1h', 'signals', 'P2', 't', 'b', '{}', ?, 0, ?)""",
                (f"a_{i}", i * 3_600_000, now_ms),
            )
    with DBWriter(dbs.execution_db) as ew:
        ew.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
        ew.execute(
            """INSERT INTO oms_events (severity, event_type, symbol, message, created_at_ms)
               VALUES ('P0', 'OLD_ERR', 'BTC/USDT:USDT', 'old', ?)""",
            (now_ms - 300_000,),
        )
        ew.execute(
            """INSERT INTO oms_events (severity, event_type, symbol, message, created_at_ms)
               VALUES ('P0', 'FRESH_ERR', 'ETH/USDT:USDT', 'fresh', ?)""",
            (now_ms - 5_000,),
        )
        ew.execute(
            """INSERT INTO oms_events (severity, event_type, symbol, message, created_at_ms)
               VALUES ('INFO', 'SKIP_ME', '', 'info', ?)""",
            (now_ms - 1_000,),
        )

    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    rt = DeliveryRuntime(cfg)
    try:
        tg = TelegramDispatcher(rt.delivery_writer, TelegramConfig(bot_token="t", chat_id="1"))
        # First alert drain anchors at seq 5
        assert _drain_market_alerts(rt, tg) == 0
        assert tg.get_state("last_alert_seq_id") == "5"
        # Fresh OMS drain MUST NOT skip recent P0 event (created within 120s)
        assert _drain_oms_p0_events(rt, tg) == 1
        assert tg.get_state("last_oms_event_id") == "3"
        outbox = tg.fetch_due_outbox(min_priority=PRIORITY_P0, max_priority=PRIORITY_P0)
        assert len(outbox) == 1 and "FRESH_ERR" in outbox[0].text
        # Report cursor ahead when market.db shrinks/resets
        tg.set_state("last_alert_seq_id", "99")
        health = rt.load_telegram_health()
        assert health["alert_cursor_ahead"] == 94
    finally:
        rt.close()

    # Recreate market.db & execution.db with id=1 and new alert/event -> cursors must reset to 0!
    dbs.market_db.unlink()
    dbs.execution_db.unlink()
    with DBWriter(dbs.market_db) as mw:
        mw.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        mw.execute(
            """INSERT INTO alerts (alert_id, symbol, tf, module, severity, title, body,
               payload_json, bar_ts, expires_at_ms, created_at_ms)
               VALUES ('a_new_1', 'SOL/USDT:USDT', '1h', 'signals', 'P2', 't2', 'b2',
               '{}', 3600000, 0, ?)""",
            (now_ms + 1000,),
        )
    with DBWriter(dbs.execution_db) as ew:
        ew.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
        ew.execute(
            """INSERT INTO oms_events (severity, event_type, symbol, message, created_at_ms)
               VALUES ('P0', 'RESET_ERR', 'SOL/USDT:USDT', 'after reset', ?)""",
            (now_ms + 2000,),
        )

    rt2 = DeliveryRuntime(cfg)
    try:
        tg2 = TelegramDispatcher(rt2.delivery_writer, TelegramConfig(bot_token="t", chat_id="1"))
        assert _drain_market_alerts(rt2, tg2) == 1
        assert _drain_oms_p0_events(rt2, tg2) == 1
        assert tg2.get_state("last_alert_seq_id") == "1"
        assert tg2.get_state("last_oms_event_id") == "1"
    finally:
        rt2.close()


def test_expire_terminal_signal_handles_malformed_json_and_deleted_plan(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    with DBWriter(dbs.market_db) as mw:
        mw.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    rt = DeliveryRuntime(cfg)
    try:
        tg = TelegramDispatcher(rt.delivery_writer, TelegramConfig(bot_token="t", chat_id="1"))
        for key, photo in (
            ("k_bad", "{not-json"),
            ("k_list", "[]"),
            ("k_gone", '{"plan_id":"missing_plan"}'),
        ):
            assert tg.enqueue(
                topic="signals", text="x", priority=1, dedup_key=key, photo_path=photo
            )
        due = tg.fetch_due_outbox(min_priority=1, max_priority=1)
        assert len(due) == 3
        for item in due:
            assert item.photo_path is not None
            assert _expire_terminal_signal(rt, tg, item.photo_path, [item.id]) is True
        assert tg.fetch_due_outbox(min_priority=1, max_priority=1) == []
    finally:
        rt.close()


def test_chart_png_distant_tp_nan_and_broken_pool_respawn(monkeypatch: pytest.MonkeyPatch) -> None:
    micro = _ohlcv(60, base=1e-9, amp=4e-11)
    req = ChartRenderRequest(
        symbol="MICRO/USDT:USDT",
        tf="1h",
        title="Test",
        ohlcv=micro,
        entry_price=1e-9,
        sl_price=9.4e-10,
        tp1_price=1.2e-9,
        tp_price=1e-7,
        layers=("liquidity", "heatmap", "early_pp"),
    )
    png = render_chart_png_sync(req)
    assert png.startswith(b"\x89PNG")

    nan_arr = _ohlcv(40, base=100.0, amp=2.0)
    bad_h = nan_arr.high.copy()
    bad_h[10] = np.nan
    nan_req = ChartRenderRequest(
        symbol="BTC/USDT:USDT",
        tf="1h",
        title="NaN",
        ohlcv=OHLCVArrays(
            open_ts=nan_arr.open_ts,
            close_ts=nan_arr.close_ts,
            open=nan_arr.open,
            high=bad_h,
            low=nan_arr.low,
            close=nan_arr.close,
            volume=nan_arr.volume,
            quote_volume=nan_arr.quote_volume,
            taker_buy_quote_volume=nan_arr.taker_buy_quote_volume,
        ),
    )
    assert render_chart_png_sync(nan_req).startswith(b"\x89PNG")

    async def run_respawn() -> None:
        renderer = AsyncChartRenderer()
        try:
            loop = asyncio.get_running_loop()
            orig = loop.run_in_executor
            calls = 0

            def boom_once(exec_: Any, fn: Any, *args: Any) -> Any:
                nonlocal calls
                calls += 1
                if calls == 1:
                    fut: asyncio.Future[bytes] = loop.create_future()
                    fut.set_exception(BrokenProcessPool("boom"))
                    return fut
                return orig(exec_, fn, *args)

            kill_calls = 0
            old_pool = renderer._pool
            orig_kill_workers = getattr(old_pool, "kill_workers", None)

            def track_kill_workers() -> None:
                nonlocal kill_calls
                kill_calls += 1
                if callable(orig_kill_workers):
                    orig_kill_workers()

            if callable(orig_kill_workers):
                monkeypatch.setattr(old_pool, "kill_workers", track_kill_workers, raising=False)
            else:
                orig_shutdown = old_pool.shutdown

                def track_shutdown(*a: Any, **kw: Any) -> None:
                    nonlocal kill_calls
                    kill_calls += 1
                    orig_shutdown(*a, **kw)

                monkeypatch.setattr(old_pool, "shutdown", track_shutdown)

            monkeypatch.setattr(loop, "run_in_executor", boom_once)
            assert await renderer.render_png(req, timeout_s=10.0) is None
            assert kill_calls == 1
            res = await renderer.render_png(req, timeout_s=10.0)
            assert res is not None and res.startswith(b"\x89PNG")
        finally:
            renderer.close()

    asyncio.run(run_respawn())


def test_telegram_terminal_http_logs_description(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _Resp:
        status = 400

        async def __aenter__(self) -> _Resp:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def read(self) -> bytes:
            return b'{"ok":false,"description":"Bad Request: chat not found"}'

    async def run() -> tuple[int | None, str]:
        with DBWriter(tmp_path / "delivery.db") as w:
            tg = TelegramDispatcher(w, TelegramConfig(bot_token="tok", chat_id="123"))
            async with aiohttp.ClientSession() as session:
                monkeypatch.setattr(
                    aiohttp.ClientSession, "post", lambda _self, *_a, **_kw: _Resp()
                )
                return await tg.send_via_bot_api(session, topic="signals", text="hi")

    with caplog.at_level(logging.ERROR, logger="pt_platform.delivery.telegram"):
        msg_id, outcome = asyncio.run(run())
    assert (msg_id, outcome) == (None, "FAILED")
    assert "chat not found" in caplog.text


def test_chart_png_hides_early_pp_and_mitigated_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    import pt_platform.delivery.chart_png as chart_png_mod
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult, LiquidityZone

    ohlcv = _ohlcv(40, base=100.0, amp=1.0)
    z_zeros = np.zeros(40, dtype=np.int64)
    z_false = np.zeros(40, dtype=bool)
    mitigated = LiquidityZone(
        zone_id="z_mit", kind="BASE", construct="PURE_BASE", direction="BULL", state="MITIGATED",
        start_idx=5, end_idx=10, confirmed_idx=11,
        start_ts=int(ohlcv.open_ts[5]), end_ts=int(ohlcv.open_ts[10]),
        confirmed_ts=int(ohlcv.open_ts[11]), top=101.0, bottom=99.0, poc=100.0, touches=3,
        swept_idx=15, swept_ts=int(ohlcv.open_ts[15]),
    )
    early_pp = LiquidityZone(
        zone_id="z_early", kind="PP", construct="PP_EARLY", direction="BEAR", state="ACTIVE",
        start_idx=18, end_idx=22, confirmed_idx=23,
        start_ts=int(ohlcv.open_ts[18]), end_ts=int(ohlcv.open_ts[22]),
        confirmed_ts=int(ohlcv.open_ts[23]), top=102.0, bottom=100.5, poc=101.2, touches=2,
    )
    empty_ld = LiquidityDetectorResult(
        zones=(), active_bull_count=z_zeros, active_bear_count=z_zeros,
        pp_signal=z_zeros, trap_signal=z_zeros, double_trap_signal=z_zeros,
        mitigated_signal=z_false, wick_poke_signal=z_zeros,
    )
    fake_ld = LiquidityDetectorResult(
        zones=(mitigated, early_pp), active_bull_count=z_zeros, active_bear_count=z_zeros,
        pp_signal=z_zeros, trap_signal=z_zeros, double_trap_signal=z_zeros,
        mitigated_signal=z_false, wick_poke_signal=z_zeros,
    )
    monkeypatch.setattr(chart_png_mod, "compute_liquidity_detector", lambda *_a, **_kw: empty_ld)
    base_png = render_chart_png_sync(
        ChartRenderRequest(
            symbol="BTC/USDT:USDT", tf="1h", title="T", ohlcv=ohlcv, layers=("liquidity",)
        )
    )
    monkeypatch.setattr(chart_png_mod, "compute_liquidity_detector", lambda *_a, **_kw: fake_ld)
    default_liq_png = render_chart_png_sync(
        ChartRenderRequest(
            symbol="BTC/USDT:USDT", tf="1h", title="T", ohlcv=ohlcv, layers=("liquidity",)
        )
    )
    early_png = render_chart_png_sync(
        ChartRenderRequest(
            symbol="BTC/USDT:USDT",
            tf="1h",
            title="T",
            ohlcv=ohlcv,
            layers=("liquidity", "early_pp"),
        )
    )
    assert default_liq_png == base_png
    assert early_png == base_png  # PP_EARLY is excluded from working zones in PNG


def test_chart_png_renders_peak_dump_thresholds_and_reversal_markers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pt_platform.delivery.chart_png as chart_png_mod
    from pt_platform.indicators.peak_dump import PeakDumpResult
    from pt_platform.indicators.reversal_zones import ReversalZonesResult

    ohlcv = _ohlcv(40, base=100.0, amp=2.0)
    n = len(ohlcv)
    z_f = np.zeros(n, dtype=np.float64)
    z_i = np.zeros(n, dtype=np.int64)

    pd_empty = PeakDumpResult(
        events=(),
        grade_code=z_i,
        z_dev=z_f,
        v_spike=z_f,
        threshold_star_high=0.0,
        overheat_zone=0.0,
        interest_zone=0.0,
        threshold_star_low=0.0,
        status="Нейтрально",
    )
    pd_levels = PeakDumpResult(
        events=(),
        grade_code=z_i,
        z_dev=z_f,
        v_spike=z_f,
        threshold_star_high=102.5,
        overheat_zone=101.5,
        interest_zone=98.5,
        threshold_star_low=97.5,
        status="Нейтрально",
    )
    monkeypatch.setattr(chart_png_mod, "compute_peak_dump", lambda *_a, **_kw: pd_empty)
    pd_none_png = render_chart_png_sync(
        ChartRenderRequest(
            symbol="BTC/USDT:USDT",
            tf="1h",
            title="PD",
            ohlcv=ohlcv,
            layers=("peak_dump",),
            entry_price=100.0,
            sl_price=98.5,
            tp_price=104.0,
        )
    )
    monkeypatch.setattr(chart_png_mod, "compute_peak_dump", lambda *_a, **_kw: pd_levels)
    pd_with_png = render_chart_png_sync(
        ChartRenderRequest(
            symbol="BTC/USDT:USDT",
            tf="1h",
            title="PD",
            ohlcv=ohlcv,
            layers=("peak_dump",),
            entry_price=100.0,
            sl_price=98.5,
            tp_price=104.0,
        )
    )
    assert pd_none_png.startswith(b"\x89PNG")
    assert pd_with_png.startswith(b"\x89PNG")
    assert pd_with_png != pd_none_png

    from collections.abc import Callable

    from matplotlib.axes import Axes

    seen_labels: dict[str, str | None] = {}
    orig_text: Callable[..., object] = Axes.text

    def _capture_text(self: Axes, x: float, y: float, s: str, **kwargs: object) -> object:
        if "Порог" in s or "Интерес" in s or "Перегрев" in s:
            ha_val = kwargs.get("ha")
            seen_labels[s] = ha_val if isinstance(ha_val, str) else None
        return orig_text(self, x, y, s, fontdict=None, **kwargs)

    monkeypatch.setattr(Axes, "text", _capture_text)
    render_chart_png_sync(
        ChartRenderRequest(
            symbol="BTC/USDT:USDT",
            tf="1h",
            title="PD",
            ohlcv=ohlcv,
            layers=("peak_dump",),
            entry_price=100.0,
            sl_price=98.5,
            tp_price=104.0,
        )
    )
    assert seen_labels
    assert all(ha == "right" for ha in seen_labels.values())

    floor = np.full(n, 97.0, dtype=np.float64)
    cap = np.full(n, 40.0, dtype=np.float64)
    dd = np.full(n, 30.0, dtype=np.float64)
    dist = np.full(n, 0.5, dtype=np.float64)
    false_arr = np.zeros(n, dtype=bool)
    touch_arr = false_arr.copy()
    touch_arr[-5] = True
    acc_arr = false_arr.copy()
    acc_arr[-3] = True

    rv_plain = ReversalZonesResult(
        macro_floor=floor,
        capitulation_index=cap,
        capitulation_ema=cap,
        touch_signal=false_arr,
        accumulation_bar=false_arr,
        drawdown_pct=dd,
        distance_atr=dist,
        regime="NEAR_FLOOR",
        status="У динамического Macro Floor",
    )
    rv_marked = ReversalZonesResult(
        macro_floor=floor,
        capitulation_index=cap,
        capitulation_ema=cap,
        touch_signal=touch_arr,
        accumulation_bar=acc_arr,
        drawdown_pct=dd,
        distance_atr=dist,
        regime="NEAR_FLOOR",
        status="Зона набора дна",
    )
    monkeypatch.setattr(chart_png_mod, "compute_reversal_zones", lambda *_a, **_kw: rv_plain)
    rv_plain_png = render_chart_png_sync(
        ChartRenderRequest(
            symbol="UNI/USDT", tf="1d", title="RV", ohlcv=ohlcv, market="spot", layers=("reversal",)
        )
    )
    monkeypatch.setattr(chart_png_mod, "compute_reversal_zones", lambda *_a, **_kw: rv_marked)
    rv_marked_png = render_chart_png_sync(
        ChartRenderRequest(
            symbol="UNI/USDT", tf="1d", title="RV", ohlcv=ohlcv, market="spot", layers=("reversal",)
        )
    )
    assert rv_plain_png.startswith(b"\x89PNG")
    assert rv_marked_png.startswith(b"\x89PNG")
    assert rv_marked_png != rv_plain_png


def test_oms_cursor_init_recovers_unresolved_old_p0_without_spamming_old_info(
    tmp_path: Path,
) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    now_ms = int(time.time() * 1000)
    with DBWriter(dbs.market_db) as mw:
        mw.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    with DBWriter(dbs.execution_db) as ew:
        ew.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
        # Old normal INFO events (> 120s) + one unresolved P0 aged 121s
        ew.execute(
            """INSERT INTO oms_events (severity, event_type, symbol, message, created_at_ms)
               VALUES ('INFO', 'SL_ATTEMPT', 'ETH/USDT:USDT', 'old info 1', ?)""",
            (now_ms - 200_000,),
        )
        ew.execute(
            """INSERT INTO oms_events (severity, event_type, symbol, message, created_at_ms)
               VALUES ('P0', 'PROTECTION_REPAIR_FAILED', 'BTC/USDT:USDT',
                       'unresolved 121s P0', ?)""",
            (now_ms - 121_000,),
        )
        ew.execute(
            """INSERT INTO oms_events (severity, event_type, symbol, message, created_at_ms)
               VALUES ('INFO', 'TP_ATTEMPT', 'SOL/USDT:USDT', 'old info 2', ?)""",
            (now_ms - 150_000,),
        )
        ew.execute(
            """INSERT INTO orders (client_order_id, account_id, mode, symbol, side, order_type,
               status, amount, created_at_ms, updated_at_ms, owner, role, protection_pending)
               VALUES ('c_pend', 'acc', 'LIVE', 'BTC/USDT:USDT', 'BUY', 'LIMIT',
                       'FILLED', 1.0, ?, ?, 'BOT', 'ENTRY', 1)""",
            (now_ms - 125_000, now_ms - 121_000),
        )

    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    rt = DeliveryRuntime(cfg)
    try:
        tg = TelegramDispatcher(rt.delivery_writer, TelegramConfig(bot_token="t", chat_id="1"))
        assert _drain_oms_p0_events(rt, tg) == 1
        assert tg.get_state("last_oms_event_id") == "3"
        outbox = tg.fetch_due_outbox(min_priority=PRIORITY_P0, max_priority=PRIORITY_P0)
        assert len(outbox) == 1
        assert "unresolved 121s P0" in outbox[0].text
        # Subsequent drain/restart produces 0 duplicates
        assert _drain_oms_p0_events(rt, tg) == 0
        assert len(tg.fetch_due_outbox(min_priority=PRIORITY_P0, max_priority=PRIORITY_P0)) == 1
    finally:
        rt.close()
