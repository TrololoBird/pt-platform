"""Delivery-only tiering and volume profile diagnostics."""

from pathlib import Path

import numpy as np
import pytest

from pt_platform.delivery.operational import (
    channel_position,
    classify,
    diagnose,
    weekend_majority,
)
from pt_platform.delivery.schemas import LiveSignalDto, OperationalFields


def test_btw_15m_reversible_distance_and_precedence() -> None:
    level = OperationalFields(distance_atr=5.1)
    classify(level)
    assert level.operational_tier == "MAP_ONLY"
    classify(level, limit=6)
    assert level.operational_tier == "WORKABLE"
    level.distance_atr = 5
    classify(level, touched=True)
    assert level.operational_tier == "MAP_ONLY"
    classify(level, early=True)
    assert level.operational_tier == "MAP_ONLY"
    classify(level, active=False)
    assert level.operational_tier == "MAP_ONLY"


def test_two_peaks_and_shift() -> None:
    volumes = np.ones(24)
    volumes[2] = 10
    volumes[15:20] = 8
    diag = diagnose(volumes, 2)
    assert diag.bins_count == 24 and diag.is_bimodal and diag.kde_shift_bins >= 5
    assert diag.prominence == pytest.approx(0.9)
    level = OperationalFields(distance_atr=1, profile_diag=diag)
    classify(level)
    assert level.operational_tier == "ALERT_YELLOW"
    assert level.tier_reasons == ["Два пика", "Сдвиг KDE"]
    assert not diagnose(np.ones(20), 9).is_bimodal
    level.profile_diag = diagnose(np.ones(7), 3)
    classify(level)
    assert level.tier_reasons == ["Мало рядов"]


def test_weekend_and_neon() -> None:
    hour = 3_600_000
    saturday = 2 * 24 * hour
    assert weekend_majority(saturday - hour, saturday + hour, hour)
    assert not weekend_majority(saturday - hour, saturday, hour)
    level = OperationalFields(distance_atr=5, is_weekend_structure=True)
    classify(level)
    assert level.operational_tier == "ALERT_YELLOW"
    level.is_weekend_structure = False
    level.neon_zone_pos = channel_position(105, 100, 110)
    classify(level)
    assert level.tier_reasons == ["Медиана канала"]
    level.neon_zone_pos = channel_position(109, 100, 110)
    classify(level)
    assert level.operational_tier == "WORKABLE"
    classify(level, counter=True)
    assert level.tier_reasons == ["Контртренд"]
    assert channel_position(99, 100, 110) == "OUTSIDE"
    assert channel_position(99, 100, 100) == "UNKNOWN"


def test_thin_profile_uses_only_base_bars_and_caches(tmp_path: Path) -> None:
    from pt_platform.delivery.operational import OperationalContext
    from pt_platform.storage.db import DBWriter, ReadOnlyPool
    from pt_platform.storage.schemas import MARKET_SCHEMA_SQL

    path = tmp_path / "market.db"
    step = 900_000
    symbol = "BTW/USDT:USDT"
    with DBWriter(path) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        with db.transaction() as conn:
            conn.execute(
                """INSERT INTO instruments VALUES (
                ?, 'BTWUSDT', 'BTW', 'USDT', 1, 1, 1, 1, 1, 1, 0, 0, 0, 0, 1, 1)""",
                (symbol,),
            )
            conn.executemany(
                "INSERT INTO candles VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    (
                        symbol,
                        "15m",
                        i * step,
                        (i + 1) * step - 1,
                        103,
                        107,
                        100,
                        103,
                        10 if i < 70 else 10000,
                        100,
                        50,
                        10,
                    )
                    for i in range(72)
                ],
            )
    with ReadOnlyPool(path) as pool:
        context = OperationalContext(pool)
        args = (symbol, "15m", 65 * step, 69 * step, 70 * step, 103.5, "15m", 1.0, False, 1)
        pos, diag = context.formation(*args)
        assert pos == "MIDDLE" and diag and diag.bins_count == 7
        assert context.formation(*args) == (pos, diag)
        assert context.formation.cache_info().hits == 1
        plan = LiveSignalDto(
            plan_id="far",
            symbol=symbol,
            tf="15m",
            strategy="profile_strategy",
            strategy_bar_ts=70 * step,
            direction="LONG",
            entry_mode="POST_ONLY",
            entry_price=60,
            sl_price=55,
            tp_price=105,
            stop_pct=8,
            created_at_ms=71 * step,
            reason="test",
            meta={
                "zone_id": f"futures:{symbol}:15m:BASE:{65 * step}:{70 * step}",
                "zone_poc": 103.5,
                "volume_source_tf": "15m",
            },
        )
        context.plan(plan, 5.0, 75 * step)
        assert plan.distance_atr == pytest.approx(43 / 7)
        assert plan.operational_tier == "MAP_ONLY" and plan.profile_diag == diag
        assert plan.age_bars == 4 and plan.age_hours == 1
        with DBWriter(path) as db, db.transaction() as conn:
            conn.execute("UPDATE candles SET high=500, close=400 WHERE open_ts>=?", (71 * step,))
        assert context.formation(*args[:-1], 2) == (pos, diag)
        with DBWriter(path) as db, db.transaction() as conn:
            conn.execute("DELETE FROM candles WHERE open_ts=?", (67 * step,))
        assert context.formation(*args[:-1], 3)[1] is None
