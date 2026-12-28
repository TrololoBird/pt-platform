"""Persistent closed-candle levels survive window shifts and collector restarts."""

from dataclasses import replace
from pathlib import Path

import numpy as np

from pt_platform.core.types import TF_MS
from pt_platform.indicators.accumulation import compact_body_range
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.higher_timeframes import HigherTimeframes, frame
from tests.test_structures import BASE, BREAK, Bar, bars


def _hourly(values: list[Bar], start: int = 0) -> OHLCVArrays:
    data = bars(values)
    opens = (np.arange(len(data)) + start) * TF_MS["1h"]
    return replace(data, open_ts=opens, close_ts=opens + TF_MS["1h"] - 1)


def test_double_trap_needs_actual_deeper_value_area_contact() -> None:
    upper = [(o+4, h+4, low+4, c+4) for o,h,low,c in BASE]
    seq = [*BASE, BREAK, *upper, (104,108,104,107)]
    for low, expected in (
        (100.9, ("ACTIVE", "MITIGATED")),
        (100, ("MITIGATED", "DOUBLE_TRAP")),
    ):
        result = compute_liquidity_detector(_hourly([*seq, (107,108,low,107)]), tf="1h")
        assert tuple(z.state for z in result.zones) == expected


def test_compact_body_range_rejects_directional_drift() -> None:
    closes = [100.,100.,100.,101.,100.,101.,101.,109.]
    assert compact_body_range(closes, closes, 7, 0, 4, min_touches=4) is None


def test_old_zone_restored_for_htf_and_consumed_once(tmp_path: Path) -> None:
    path = tmp_path / "market.db"
    seq = [*BASE, BREAK, *([(103.,104.,102.,103.)] * 510)]
    with DBWriter(path) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        first = HigherTimeframes(db).native_liquidity("BTC", "1h", _hourly(seq[:500]))
        zone = first.zones[0]
        row1 = db.fetchone("SELECT state FROM structural_zones WHERE zone_id=?", (zone.zone_id,))
        assert row1 is not None and row1[0] == "ACTIVE"
    with DBWriter(path) as db:
        context = HigherTimeframes(db)
        window = _hourly(seq[-500:], len(seq)-500)
        restored = context.native_liquidity("BTC", "1h", window)
        assert frame("BTC","1h",window,restored).zones[0].zone_id == zone.zone_id
        assert restored.zones[0].confirmed_idx < 0
        assert restored.active_bull_count[-1] == 1
        seq.append((103., 104., 100., 103.))
        touched = _hourly(seq[-500:], len(seq)-500)
        result = context.native_liquidity("BTC","1h",touched)
        assert result.zones[0].state == "MITIGATED"
        assert result.mitigated_signal[-1]
        assert result.zones[0].swept_ts == touched.open_ts[-1]
        old = HigherTimeframes(db).native_liquidity("BTC","1h",window)
        assert not any(z.state == "MITIGATED" for z in old.zones)
        again = HigherTimeframes(db).native_liquidity("BTC","1h",touched)
        assert not frame("BTC","1h",touched,again).zones
        row2 = db.fetchone("SELECT state FROM structural_zones WHERE zone_id=?", (zone.zone_id,))
        assert row2 is not None and row2[0] == "MITIGATED"


def test_structural_zones_causal_no_lookahead_and_no_overwrite(tmp_path: Path) -> None:
    """Evaluating a historical bar must not leak future state or overwrite newer DB rows."""
    from pt_platform.storage.structural_zones import (
        load_active_structural_zones,
        sync_structural_zones,
    )

    path = tmp_path / "market.db"
    seq = [*BASE, BREAK, *([(103.0, 104.0, 102.0, 103.0)] * 510)]
    with DBWriter(path) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        htf = HigherTimeframes(db)
        first = htf.native_liquidity("BTC", "1h", _hourly(seq[:500]))
        zone = first.zones[0]
        # Advance past 500 bars and mitigate zone at bar t2.
        seq_mit = [*seq, (103.0, 104.0, 100.0, 103.0)]
        t2_bars = _hourly(seq_mit[-500:], len(seq_mit) - 500)
        htf.native_liquidity("BTC", "1h", t2_bars)
        after = db.fetchone(
            "SELECT state, updated_at_ms FROM structural_zones WHERE zone_id=?",
            (zone.zone_id,),
        )
        assert after is not None and after[0] == "MITIGATED"
        t2_updated = int(after[1])

        # Historical replay at t1 (< t2) must NOT overwrite MITIGATED row or return future state.
        t1_bars = _hourly(seq[-500:], len(seq) - 500)
        assert t1_bars.close_ts is not None
        t1_close = int(t1_bars.close_ts[-1])
        assert t1_close < t2_updated
        hist_liq = compute_liquidity_detector(t1_bars, tf="1h")
        restored = sync_structural_zones(db, "BTC", "1h", hist_liq, t1_bars, now_ms=t1_close)
        assert not any(z.state == "MITIGATED" for z in restored)
        persisted = db.fetchone(
            "SELECT state, updated_at_ms FROM structural_zones WHERE zone_id=?",
            (zone.zone_id,),
        )
        assert persisted is not None and persisted[0] == "MITIGATED"
        assert int(persisted[1]) == t2_updated
        # F11: causal load at t1_close (< t2_updated) reconstructs zone as ACTIVE (not MITIGATED)
        # instead of dropping it or leaking future state!
        hist_rows = load_active_structural_zones(
            db, "BTC", "1h", max_confirmed_ts=t1_close, max_updated_ts=t1_close
        )
        assert [z.zone_id for z, *_ in hist_rows] == [zone.zone_id]
        hist_z = hist_rows[0][0]
        assert hist_z.state == "ACTIVE" and hist_z.direction == "BULL" and hist_z.swept_ts is None
        # An untouched ACTIVE aged zone updated at t2 must STILL be visible at historical t1 < t2.
        with db.transaction() as conn:
            conn.execute(
                """INSERT INTO structural_zones (
                    symbol, tf, zone_id, kind, construct, direction, state,
                    bottom, top, poc, start_ts, end_ts, confirmed_ts, touches, updated_at_ms
                ) VALUES (
                    'BTC', '1h', 'z_untouched_active', 'BASE', 'PURE_BASE', 'BULL', 'ACTIVE',
                    95.0, 97.0, 96.0, 0, 1, ?, 4, ?
                )""",
                (t1_close - 10_000, t2_updated),
            )
        untouched = load_active_structural_zones(
            db, "BTC", "1h", max_confirmed_ts=t1_close, max_updated_ts=t1_close
        )
        assert {z.zone_id for z, *_ in untouched} == {zone.zone_id, "z_untouched_active"}


def test_structural_zones_1d_synced_by_higher_timeframes_load(tmp_path: Path) -> None:
    """HigherTimeframes.load must populate 1d rows in structural_zones (not just 15m/1h/4h)."""
    from pt_platform.core.types import Candle
    from pt_platform.storage.market_store import write_candles

    path = tmp_path / "market.db"
    d1 = TF_MS["1d"]
    seq = [*BASE, BREAK, (103.0, 104.0, 102.0, 103.0), (103.0, 104.0, 102.0, 103.0)]
    while len(seq) < 30:
        seq.append((103.0, 104.0, 102.0, 103.0))
    t0 = 1_700_000_000_000 // d1 * d1
    candles = tuple(
        Candle(
            "BTC",
            "1d",
            t0 + i * d1,
            t0 + (i + 1) * d1 - 1,
            float(o),
            float(h),
            float(low),
            float(c),
            100.0,
            10_000.0,
            5_000.0,
            10,
            True,
        )
        for i, (o, h, low, c) in enumerate(seq)
    )
    with DBWriter(path) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        write_candles(db, candles)
        close_ms = t0 + len(seq) * d1 - 1
        HigherTimeframes(db).load("BTC", "15m", close_ms)
        row = db.fetchone("SELECT COUNT(*) FROM structural_zones WHERE symbol='BTC' AND tf='1d'")
        assert row is not None and int(row[0]) >= 1


def test_prune_terminal_structural_zones_keeps_active_and_pinned(tmp_path: Path) -> None:
    """Retention prunes old terminal zones only; keeps ACTIVE/TRAP/DOUBLE_TRAP & pinned."""
    from pt_platform.storage.structural_zones import prune_terminal_structural_zones

    path = tmp_path / "market.db"
    cutoff = 1_700_000_000_000
    old_ts = cutoff - 10_000
    new_ts = cutoff + 10_000
    with DBWriter(path) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        rows = [
            ("z_old_mit", "MITIGATED", old_ts),
            ("z_old_inv", "INVALIDATED", old_ts),
            ("z_old_chop", "CHOPPED", old_ts),
            ("z_old_chop_pin", "CHOPPED", old_ts),
            ("z_old_active", "ACTIVE", old_ts),
            ("z_old_trap", "TRAP", old_ts),
            ("z_old_dt", "DOUBLE_TRAP", old_ts),
            ("z_new_mit", "MITIGATED", new_ts),
        ]
        with db.transaction() as conn:
            conn.executemany(
                """INSERT INTO structural_zones (
                    symbol, tf, zone_id, kind, construct, direction, state,
                    bottom, top, poc, start_ts, end_ts, confirmed_ts, touches, updated_at_ms
                ) VALUES ('BTC', '1h', ?, 'BASE', 'PURE_BASE', 'BULL', ?,
                          100.0, 102.0, 101.0, 0, 1, 2, 4, ?)""",
                rows,
            )
        deleted = prune_terminal_structural_zones(
            db, cutoff_ms=cutoff, keep_zone_ids=frozenset({"z_old_chop_pin"})
        )
        assert deleted == 3
        left = {
            str(r[0]) for r in db.fetchall("SELECT zone_id FROM structural_zones")
        }
        assert left == {
            "z_old_chop_pin",
            "z_old_active",
            "z_old_trap",
            "z_old_dt",
            "z_new_mit",
        }


def test_f12_first_touch_ts_preserved_across_window_shift(tmp_path: Path) -> None:
    """F12: restoring a previously touched zone must keep its original first_touch_ts."""
    from pt_platform.storage.structural_zones import (
        load_active_structural_zones,
        sync_structural_zones,
    )

    path = tmp_path / "market.db"
    orig_touch_ts = 12_345
    with DBWriter(path) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        db.execute(
            """INSERT INTO structural_zones (
                symbol, tf, zone_id, kind, construct, direction, state,
                bottom, top, poc, val, vah, start_ts, end_ts, confirmed_ts,
                first_touch_ts, touches, updated_at_ms
            ) VALUES (
                'BTC', '1h', 'z_touched', 'BASE', 'PURE_BASE', 'BULL', 'ACTIVE',
                99.0, 101.0, 100.0, 99.2, 100.8, 0, 1000, 2000, ?, 4, 5000
            )""",
            (orig_touch_ts,),
        )
        loaded = load_active_structural_zones(db, "BTC", "1h")
        assert len(loaded) == 1
        assert loaded[0][0].first_touch_idx == -10
        assert loaded[0][4] == orig_touch_ts
        shifted = _hourly([(103.0, 104.0, 102.0, 103.0)] * 20, start=1)
        assert shifted.close_ts is not None
        empty_liq = compute_liquidity_detector(shifted, tf="1h")
        sync_structural_zones(db, "BTC", "1h", empty_liq, shifted, now_ms=int(shifted.close_ts[-1]))
        row = db.fetchone(
            "SELECT first_touch_ts FROM structural_zones WHERE zone_id='z_touched'"
        )
        assert row is not None and int(row[0]) == orig_touch_ts


def test_structural_zones_persists_beyond_500_bars_and_records_chopped(tmp_path: Path) -> None:
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult, LiquidityZone
    from pt_platform.storage.structural_zones import sync_structural_zones

    step = TF_MS["15m"]
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        zone = LiquidityZone(
            zone_id="futures:BTC/USDT:USDT:15m:BASE:0:10", kind="BASE", construct="PURE_BASE",
            direction="BULL", state="ACTIVE", start_idx=0, end_idx=5, confirmed_idx=6,
            start_ts=0, end_ts=5 * step, confirmed_ts=7 * step - 1,
            top=102.0, bottom=98.0, poc=100.0, touches=4, val=99.0, vah=101.0,
        )

        def _mk(start_i: int, px: float) -> OHLCVArrays:
            t_arr = np.arange(start_i, start_i + 10, dtype=np.int64) * step
            vals = np.full(10, px)
            return OHLCVArrays(
                open_ts=t_arr, open=vals, high=vals + 1.0, low=vals - 1.0, close=vals,
                volume=np.full(10, 100.0), quote_volume=np.full(10, 100.0 * px),
                taker_buy_quote_volume=np.full(10, 50.0 * px), close_ts=t_arr + step - 1,
            )

        def _res(zones: tuple[LiquidityZone, ...]) -> LiquidityDetectorResult:
            z_i, z_b = np.zeros(10, dtype=np.int64), np.zeros(10, dtype=bool)
            return LiquidityDetectorResult(zones, z_i, z_i, z_i, z_i, z_i, z_b, z_i, ())

        b0, b_far, b_chop = _mk(0, 105.0), _mk(600, 108.0), _mk(610, 100.0)
        assert b0.close_ts is not None and b_far.close_ts is not None
        assert b_chop.close_ts is not None
        assert sync_structural_zones(
            writer, "BTC/USDT:USDT", "15m", _res((zone,)), b0, now_ms=int(b0.close_ts[-1])
        ) == ()
        for start in range(10, 600, 10):
            sync_structural_zones(
                writer, "BTC/USDT:USDT", "15m", _res(()), _mk(start, 108.), now_ms=0
            )
        aged = sync_structural_zones(
            writer, "BTC/USDT:USDT", "15m", _res(()), b_far, now_ms=int(b_far.close_ts[-1])
        )
        assert len(aged) == 1 and aged[0].zone_id == zone.zone_id and aged[0].state == "ACTIVE"
        assert sync_structural_zones(
            writer, "BTC/USDT:USDT", "15m", _res(()), b_chop, now_ms=int(b_chop.close_ts[-1])
        ) == ()
        row = writer.fetchone(
            "SELECT state, swept_ts FROM structural_zones WHERE zone_id=?", (zone.zone_id,)
        )
        assert row is not None and row[0] == "CHOPPED" and row[1] is not None
        assert sync_structural_zones(
            writer, "BTC/USDT:USDT", "15m", _res(()), b_far, now_ms=int(b_far.close_ts[-1])
        ) == aged


def test_historical_replay_preserves_trap_state_across_later_updates(tmp_path: Path) -> None:
    """F11 replay chain: t1 ACTIVE/BULL -> t2 TRAP/BEAR -> t3 TRAP/BEAR -> t4 MITIGATED."""
    from pt_platform.storage.structural_zones import (
        load_active_structural_zones,
        sync_structural_zones,
    )

    path = tmp_path / "market.db"
    seq = [*BASE, BREAK, *([(103.0, 104.0, 102.0, 103.0)] * 510)]
    with DBWriter(path) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        htf = HigherTimeframes(db)
        first = htf.native_liquidity("BTC", "1h", _hourly(seq[:500]))
        zone = first.zones[0]
        zid = zone.zone_id

        # t1: aged ACTIVE/BULL beyond 500-bar window.
        t1_bars = _hourly(seq[-500:], len(seq) - 500)
        assert t1_bars.close_ts is not None
        t1_ms = int(t1_bars.close_ts[-1])
        r1 = htf.native_liquidity("BTC", "1h", t1_bars)
        assert any(
            z.zone_id == zid and z.state == "ACTIVE" and z.direction == "BULL"
            for z in r1.zones
        )

        # t2: impulsive breakdown flips aged zone to TRAP/BEAR.
        seq_t2 = [*seq, (103.0, 103.2, 97.0, 97.5)]
        t2_bars = _hourly(seq_t2[-500:], len(seq_t2) - 500)
        assert t2_bars.close_ts is not None
        t2_ms = int(t2_bars.close_ts[-1])
        r2 = htf.native_liquidity("BTC", "1h", t2_bars)
        t2_z = next(z for z in r2.zones if z.zone_id == zid)
        assert t2_z.state == "TRAP" and t2_z.direction == "BEAR"

        # Replay t1 while DB holds TRAP/BEAR -> ACTIVE/BULL and DB untouched.
        replay_t1 = load_active_structural_zones(
            db, "BTC", "1h", max_confirmed_ts=t1_ms, max_updated_ts=t1_ms
        )
        assert [(z.zone_id, z.state, z.direction) for z, *_ in replay_t1] == [
            (zid, "ACTIVE", "BULL")
        ]
        sync_structural_zones(
            db, "BTC", "1h", compute_liquidity_detector(t1_bars, tf="1h"), t1_bars, now_ms=t1_ms
        )
        row_after_t1 = db.fetchone(
            "SELECT state, direction FROM structural_zones WHERE zone_id=?", (zid,)
        )
        assert row_after_t1 is not None and (row_after_t1[0], row_after_t1[1]) == ("TRAP", "BEAR")

        # t3: quiet bar advances updated_at_ms to t3 while remaining TRAP/BEAR.
        seq_t3 = [*seq_t2, (97.5, 98.0, 97.0, 97.2)]
        t3_bars = _hourly(seq_t3[-500:], len(seq_t3) - 500)
        assert t3_bars.close_ts is not None
        t3_ms = int(t3_bars.close_ts[-1])
        htf.native_liquidity("BTC", "1h", t3_bars)
        row_t3 = db.fetchone(
            "SELECT state, updated_at_ms, trap_ts FROM structural_zones WHERE zone_id=?", (zid,)
        )
        assert row_t3 is not None and row_t3[0] == "TRAP" and int(row_t3[1]) == t3_ms
        assert row_t3[2] is not None

        # Replay t2 while DB updated_at_ms == t3 -> TRAP/BEAR with exact zone_id.
        replay_t2_at_t3 = load_active_structural_zones(
            db, "BTC", "1h", max_confirmed_ts=t2_ms, max_updated_ts=t2_ms
        )
        assert [
            (z.zone_id, z.state, z.direction, z.impulsive_break, z.first_touch_idx)
            for z, *_ in replay_t2_at_t3
        ] == [(zid, "TRAP", "BEAR", True, None)]

        # t4: retest from below and rejection mitigates the BEAR TRAP.
        seq_t4 = [*seq_t3, (97.2, 100.5, 96.8, 97.0)]
        t4_bars = _hourly(seq_t4[-500:], len(seq_t4) - 500)
        htf.native_liquidity("BTC", "1h", t4_bars)
        row_t4 = db.fetchone(
            "SELECT state, swept_ts FROM structural_zones WHERE zone_id=?", (zid,)
        )
        assert row_t4 is not None and row_t4[0] == "MITIGATED" and row_t4[1] is not None

        # Replaying t2 and t1 after t4 MITIGATED still returns TRAP/BEAR and ACTIVE/BULL.
        replay_t2_after_t4 = load_active_structural_zones(
            db, "BTC", "1h", max_confirmed_ts=t2_ms, max_updated_ts=t2_ms
        )
        assert [(z.zone_id, z.state, z.direction) for z, *_ in replay_t2_after_t4] == [
            (zid, "TRAP", "BEAR")
        ]
        replay_t1_after_t4 = load_active_structural_zones(
            db, "BTC", "1h", max_confirmed_ts=t1_ms, max_updated_ts=t1_ms
        )
        assert [(z.zone_id, z.state, z.direction) for z, *_ in replay_t1_after_t4] == [
            (zid, "ACTIVE", "BULL")
        ]
        final_row = db.fetchone("SELECT state FROM structural_zones WHERE zone_id=?", (zid,))
        assert final_row is not None and final_row[0] == "MITIGATED"


def test_zone_snapshot_before_repeated_flip_and_gap(tmp_path: Path) -> None:
    from pt_platform.storage.structural_zones import (
        load_active_structural_zones,
        prune_terminal_structural_zones,
        sync_structural_zones,
        upsert_structural_zones,
    )

    data = _hourly([*BASE, BREAK, (103., 104., 102., 103.)])
    zone = compute_liquidity_detector(data, tf="1h").zones[0]
    trap = replace(zone, state="TRAP", direction="BEAR", trap_idx=6)
    later = replace(trap, direction="BULL", trap_idx=7, poc=trap.poc + 0.1)
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        for i, z in enumerate((trap, trap, later), 30):
            upsert_structural_zones(
                db, "BTC", "1h", [z], data.open_ts.tolist(), as_of_close_ms=i * TF_MS["1h"] - 1
            )
        old = load_active_structural_zones(db, "BTC", "1h", max_updated_ts=31 * TF_MS["1h"] - 1)
        assert [(z.state, z.direction, z.poc) for z, *_ in old] == [("TRAP", "BEAR", trap.poc)]
        assert len(db.fetchall("SELECT * FROM structural_zone_history")) == 2
        far = _hourly([(103., 104., 102., 103.)] * 20, start=1000)
        empty = compute_liquidity_detector(far, tf="1h")
        assert not sync_structural_zones(db, "BTC", "1h", empty, far, now_ms=0)
        assert not load_active_structural_zones(db, "BTC", "1h")
        assert prune_terminal_structural_zones(db, cutoff_ms=1021 * TF_MS["1h"]) == 1
        assert not db.fetchall("SELECT * FROM structural_zone_history")


def test_joe_hourly_writer_restores_zone_when_only_prefix_drops(tmp_path: Path) -> None:
    """The 501st close drops a pre-base candle, while the base still starts at index 1."""
    import pytest

    from pt_platform.config import DatabasePaths, PlatformConfig
    from pt_platform.core.types import Candle
    from pt_platform.delivery.runtime import DeliveryRuntime
    from pt_platform.storage.market_store import load_market_snapshot, write_candles

    # JOE 1h, OHLC in ticks and volume through confirmation. Keep subsequent bars above VA.
    origin, step, tick = 1796493600000, TF_MS["1h"], 1e-5
    symbol = "JOE/USDT:USDT"
    rows = [
        (1499, 1502, 1465, 1472, 2495299), (1473, 1473, 1451, 1469, 1930955),
        (1471, 1487, 1468, 1477, 1578953), (1476, 1507, 1474, 1501, 1807707),
        (1502, 1511, 1485, 1486, 1268415), (1487, 1500, 1470, 1500, 1936455),
        (1500, 1511, 1492, 1496, 2411689), (1496, 1512, 1484, 1507, 2523699),
        (1505, 1514, 1491, 1502, 1786642), (1500, 1519, 1488, 1497, 3099141),
        (1497, 1499, 1469, 1476, 1510886), (1476, 1486, 1465, 1474, 2081137),
        (1472, 1496, 1467, 1492, 1532158), (1492, 1501, 1488, 1500, 908330),
        (1498, 1510, 1498, 1507, 740288), (1506, 1530, 1499, 1520, 2037981),
        (1519, 1530, 1509, 1521, 1941804), (1524, 1529, 1517, 1526, 1169174),
        (1524, 1575, 1520, 1560, 2725957),
    ] + [(1560, 1570, 1550, 1560, 1000000)] * 482
    candles = [
        Candle(symbol, "1h", origin + i * step, origin + (i + 1) * step - 1,
               o / 1e5, h / 1e5, low / 1e5, c / 1e5, float(v), v * c / 1e5, 0., 1)
        for i, (o, h, low, c, v) in enumerate(rows)
    ]
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "ui.db")
    with DBWriter(dbs.market_db) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        write_candles(db, candles)
        snap = load_market_snapshot(db, symbol, "1h", limit=501)
        assert snap is not None and snap.n_bars == 501
        full = OHLCVArrays.from_snapshot(snap)
        expected = compute_liquidity_detector(full, symbol=symbol, tf="1h", tick_size=tick).zones[0]
        assert expected.poc == pytest.approx(0.01494) and expected.start_idx == 2
        prev = load_market_snapshot(db, symbol, "1h", as_of_open_ts=candles[-2].open_ts)
        curr = load_market_snapshot(db, symbol, "1h")
        assert prev and curr and prev.n_bars == curr.n_bars == 500
        first = HigherTimeframes(db).native_liquidity(
            symbol, "1h", OHLCVArrays.from_snapshot(prev), tick_size=tick
        )
        assert first.zones[0].zone_id == expected.zone_id
        shifted = OHLCVArrays.from_snapshot(curr)
        assert not compute_liquidity_detector(shifted, symbol=symbol, tf="1h", tick_size=tick).zones
        htf = HigherTimeframes(db)
        for _ in range(2):
            restored = htf.native_liquidity(symbol, "1h", shifted, tick_size=tick)
            assert [z.zone_id for z in restored.zones] == [expected.zone_id]
            assert restored.zones[0].confirmed_idx == 17
            assert restored.zones[0].state == "ACTIVE" and restored.active_bull_count[-1] == 1
            cached = htf.cache.get(symbol, "1h", candles[-1].open_ts)
            assert cached and cached.native.zones == restored.zones
    runtime = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        visible = runtime.get_or_compute_indicators(symbol, "1h").liq.zones
        assert [(z.zone_id, z.poc) for z in visible] == [(expected.zone_id, expected.poc)]
    finally:
        runtime.close()


def test_window_aliases_are_merged_once_per_confirmation_and_box_size() -> None:
    from pt_platform.storage.structural_zones import merge_structural_memory

    bars_1h = _hourly([*BASE, BREAK], start=10)
    raw = compute_liquidity_detector(bars_1h, tf="1h")
    original = raw.zones[0]
    shifted = replace(original, zone_id="shifted", start_ts=original.start_ts + TF_MS["1h"])
    macro = replace(original, zone_id="macro", start_ts=TF_MS["1h"])
    pp = replace(original, zone_id="pp", kind="PP", construct="PP_TRUE")
    merged = merge_structural_memory(raw, (shifted, macro, pp), "1h")
    assert merged.zones == (macro, pp, original)
    assert merged.active_bull_count[-1] == 3
    spent = replace(raw, zones=(replace(original, state="MITIGATED"),))
    assert merge_structural_memory(spent, (shifted,), "1h") is spent
    empty = compute_liquidity_detector(_hourly([*BASE]), tf="1h")
    restored = merge_structural_memory(empty, (shifted, original), "1h")
    assert restored.zones == (original,)
    assert restored.active_bull_count[-1] == 1
