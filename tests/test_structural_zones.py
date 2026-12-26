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
        # Direct causal load with max_updated_ts=t1_close must also exclude future-mutated rows.
        assert not load_active_structural_zones(
            db, "BTC", "1h", max_confirmed_ts=t1_close, max_updated_ts=t1_close
        )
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
        assert [z.zone_id for z, *_ in untouched] == ["z_untouched_active"]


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
