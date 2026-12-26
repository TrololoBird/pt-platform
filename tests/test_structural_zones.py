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
