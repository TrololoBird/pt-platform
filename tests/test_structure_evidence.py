from pt_platform.indicators.structure_evidence import Visit, range_evidence


def test_r01_unequal_impulses() -> None:
    for sign in (1, -1):
        visits = tuple(
            Visit(i, 100 + sign * p, (i % 2 == 0) == (sign > 0))
            for i, p in enumerate((10, 0, 8, 4))
        )
        for i in range(4):
            assert range_evidence(visits[:i], cutoff=i) is None
        result = range_evidence(visits, cutoff=3, closed_exit=4)
        assert result and result.exit_ts is None and result.first == visits[0]
        assert range_evidence(visits, cutoff=4, closed_exit=4) == type(result)(
            visits[0], visits[1], visits[2], 3, 3, 4
        )
        assert range_evidence((*visits[:3], Visit(3, 100 + sign * 5, sign < 0)), cutoff=3) is None


def test_r04_legacy_range_geometry() -> None:
    from pt_platform.collector.signal_tracker import _zone_from_meta

    for poc in ("null", "12"):
        zone = _zone_from_meta({
            "meta_json": '{"setup_type":"SETUP2_RANGE","zone_bottom":10,"zone_top":20,"zone_poc":'
            + poc + "}",
            "direction": "LONG",
            "created_at_ms": 1,
        })
        assert zone and zone.kind == "RANGE" and zone.poc == 15


def test_r06_r07_evidence() -> None:
    from pt_platform.indicators.structure_evidence import LevelEvidence

    for traded in (True, False, None):
        level = LevelEvidence("v1", 20, 10, 20, (2, 19), traded)
        assert level.double_trap() is (None if traded is None else not traded)
        for low, expected in ((21, "OUTSIDE"), (20, "BOX"), (17, "VALUE_AREA"), (15, "POC")):
            assert level.contact(low, 23, 13, 15, 17) == expected


def test_separate_pullback_formation_exit_and_future_pass() -> None:
    from pt_platform.indicators.structure_evidence import LevelEvidence

    points = (Visit(0, 110, True), Visit(1, 100, False), Visit(2, 108, True))
    history = (*points, Visit(5, 100, False))
    for end in range(8):
        result = range_evidence(history, cutoff=end, pullbacks=((3, 104),), closed_exit=6)
        if end < 3:
            assert result is None
            continue
        assert result and result.potential_ts == 3
        assert result.formed_ts == (5 if end >= 5 else None)
        assert result.exit_ts == (6 if end >= 6 else None)
        assert result.first.price == 110 and result.second.price == 100
    assert range_evidence((*points[:2], Visit(2, float("nan"), True), history[3]), cutoff=5) is None
    level = LevelEvidence("v", 20, 10, 20, (2, 19, 21), False)
    assert level.double_trap() is True
    assert level.contact(float("nan"), 23, 13, 15, 17) == "UNKNOWN"


def test_restored_range_keeps_measured_profile_on_retest() -> None:
    import pytest

    from pt_platform.collector.signal_tracker import _UnknownProfile, _zone_from_meta
    from pt_platform.indicators.liquidity_detector import _advance

    meta = ('{"setup_type":"RANGE","entry_origin":"FRVP_POC","zone_kind":"RANGE",'
            '"zone_bottom":100,"zone_top":110,"zone_poc":102,"zone_val":101,"zone_vah":103}')
    state = {"meta_json": meta, "direction": "LONG", "created_at_ms": 1}
    zone = _zone_from_meta(state)
    assert zone and (zone.val, zone.poc, zone.vah) == (101, 102, 103)
    updated, event = _advance(zone, 1, 2, 105, 106, 102, 105.5, [105, 105.5], 2)
    assert event and updated.first_touch_idx == 1 and updated.state == "MITIGATED"
    with pytest.raises(_UnknownProfile):
        _zone_from_meta({**state, "meta_json": meta.replace("102", "105")})


def test_fourth_before_half_pullback_is_not_confirmation() -> None:
    from pt_platform.indicators.accumulation import find_accumulation

    high: list[float] = [110, 102, 110, 100, 100, 100]
    low: list[float] = [104, 50, 104, 82, 75, 95]
    box = find_accumulation(high, low, 6, 40)
    assert box and box.touches == 4 and box.stage == "POTENTIAL_RANGE"
    assert box.potential_idx == 4 and box.formed_idx is None
    assert find_accumulation(high, low, 6, 40, min_touches=4) is None


def test_exit_does_not_reopen_old_range() -> None:
    from pt_platform.indicators.liquidity_detector import current_accumulation
    from tests.test_structures import BASE, bars

    seq = [*BASE, (101, 101.26, 100.99, 101.25), (101.25, 101.26, 101.01, 101.20)]
    prior = current_accumulation(bars(BASE))
    assert prior and (prior.bottom, prior.top) == (99, 101)
    for n in (21, 22):
        assert current_accumulation(bars(seq[:n])) is None
    new = current_accumulation(bars([*seq, *BASE]))
    assert new and new.start_idx >= len(seq) - 1
    assert new.formed_idx is not None and new.formed_idx > 21


def test_delayed_external_bar_allows_independent_visits() -> None:
    from pt_platform.indicators.liquidity_detector import current_accumulation
    from tests.test_structures import BASE, bars

    seq = [
        *BASE, (101, 101.26, 100.99, 101.25), (101.25, 101.26, 100.99, 101.20),
        (101.20, 101.30, 101.10, 101.20), *BASE,
    ]
    data = bars(seq)
    original = current_accumulation(data.slice_prefix(20))
    assert original and original.start_idx == 0
    for n in range(21, 44):
        box = current_accumulation(data.slice_prefix(n))
        if n < 27:
            assert box is None
        else:
            assert box and box.start_idx == 23 and box.formed_idx == 26
            assert box.touches == n - 23 and (box.bottom, box.top) == (99, 101)
    assert current_accumulation(data.slice_prefix(20)) == original
