"""Causal swing, fixed-range volume and liquidity lifecycle regressions."""

import numpy as np
import pytest

from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector

Bar = tuple[float, float, float, float]


def bars(values: list[Bar]) -> OHLCVArrays:
    o, h, low, c = np.array(values, dtype=float).T
    v = np.ones_like(o)
    return OHLCVArrays(np.arange(len(o)), o, h, low, c, v, v * c, v * c / 2)


BASE: list[Bar] = [(100, 101, 99.9, 100), (100, 100.1, 99, 100)] * 10
BREAK: Bar = (100, 104, 99.9, 103)


@pytest.mark.parametrize("early", [True, False])
@pytest.mark.parametrize("mirror", [True, False])
def test_pp_requires_two_full_bodies_after_swing_sequence(early: bool, mirror: bool) -> None:
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 24
    seq[4] = (102, 105, 100, 104)
    seq[9] = (99, 100, 96, 98)
    seq[14] = (101, 104 if early else 108, 100, 102)
    seq[18:21] = [(99, 100, 94, 95), (95, 96, 92, 93), (93, 94, 90, 91)]
    if mirror:
        seq = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in seq]
    data = bars(seq)
    result = compute_liquidity_detector(data)
    assert not result.pp_signal[:20].any()
    assert result.pp_signal[20] == (1 if mirror else -1)
    zone = next(z for z in result.zones if z.kind == "PP")
    assert zone.start_idx == 9
    assert (zone.bottom, zone.top) == ((102, 104) if mirror else (96, 98))
    assert zone.construct == ("EARLY_PP" if early else "SWING_BREAK")
    for end in range(1, len(data) + 1):
        pref = compute_liquidity_detector(data.slice_prefix(end))
        assert pref.pp_signal[-1] == result.pp_signal[end - 1]


def test_touch_without_reaction_then_recovery() -> None:
    data = bars([*BASE, BREAK, (103, 104, 99.8, 100), (100, 103, 99, 102)])
    first = compute_liquidity_detector(data.slice_prefix(22))
    assert first.zones[0].state == "ACTIVE"
    assert not first.first_touch_events[0].reaction_ok
    full = compute_liquidity_detector(data)
    assert full.zones[0].swept_idx == 22
    assert len(full.first_touch_events) == 1


def test_pierce_does_not_flip_or_refresh() -> None:
    data = bars([*BASE, BREAK, (102, 104, 97, 103)])
    result = compute_liquidity_detector(data)
    assert not result.trap_signal.any() and not result.double_trap_signal.any()
    assert result.zones[0].state == "MITIGATED"


def test_double_trap_needs_two_impulses_and_resets_contact() -> None:
    data = bars([*BASE, BREAK, (103, 104, 96, 97), (97, 104, 96, 103), (103, 104, 100, 102)])
    result = compute_liquidity_detector(data)
    assert result.trap_signal[21] == -1
    assert result.double_trap_signal[22] == 1
    assert result.first_touch_events[-1].zone.state == "DOUBLE_TRAP"
    assert result.first_touch_events[-1].zone.direction == "BULL"
    assert result.first_touch_events[-1].bar_idx == 23


def test_four_points_and_closed_exit_required() -> None:
    data = bars([*BASE, BREAK])
    assert not compute_liquidity_detector(data.slice_prefix(20)).zones
    assert compute_liquidity_detector(data).zones[0].touches >= 4
    assert not compute_liquidity_detector(bars([*BASE[:3], BREAK])).zones


def test_uni_four_hour_profile_contains_all_pre_exit_bars() -> None:
    # UNI/USDT:USDT, 2026-12-01 08:00 through the 2026-12-03 04:00 UTC exit.
    from pt_platform.indicators.liquidity_detector import current_accumulation

    rows = [
        (4.946, 4.980, 4.895, 4.937, 2619606),
        (4.938, 4.979, 4.861, 4.948, 5430306),
        (4.948, 4.982, 4.891, 4.929, 2549661),
        (4.929, 4.957, 4.776, 4.810, 2472646),
        (4.810, 4.820, 4.752, 4.788, 2430664),
        (4.789, 4.853, 4.781, 4.817, 1917051),
        (4.816, 4.908, 4.799, 4.891, 2761081),
        (4.891, 4.953, 4.809, 4.857, 4441425),
        (4.857, 4.901, 4.811, 4.873, 2147742),
        (4.873, 4.901, 4.709, 4.733, 3177344),
        (4.734, 4.845, 4.731, 4.815, 2910942),
        (4.815, 4.836, 4.442, 4.488, 11979825),
    ]
    data = bars([(o, h, low, c) for o, h, low, c, _ in rows])
    data.volume[:] = [r[4] for r in rows]
    before = data.slice_prefix(11)
    box = current_accumulation(before)
    assert box is not None and box.touches == 4
    assert not compute_liquidity_detector(before).zones
    (zone,) = compute_liquidity_detector(data).zones
    assert (zone.start_idx, zone.end_idx, zone.confirmed_idx) == (0, 10, 11)
    assert (zone.direction, zone.bottom, zone.top) == ("BEAR", 4.709, 4.982)
    assert 4.895 < zone.poc < 4.901
    data.volume[-1] *= 100
    assert compute_liquidity_detector(data).zones == (zone,)
    data.volume[:-1] = 0
    assert not compute_liquidity_detector(data).zones


@pytest.mark.parametrize(
    ("bottom", "top", "construct", "state"),
    [
        (101.25, 102.5, "BASE_PLUS_BASE", "ACTIVE"),
        (100.0, 102.0, "BASE_ON_BASE", "MITIGATED"),
        (99.5, 100.5, "BASE_IN_BASE", "CHOPPED"),
    ],
)
def test_linked_bases_include_outer_stop(
    bottom: float,
    top: float,
    construct: str,
    state: str,
) -> None:
    mid = (bottom + top) / 2
    second: list[Bar] = [(mid, top, mid, mid), (mid, mid, bottom, mid)] * 4
    data = bars([*BASE, BREAK, *second, (mid, 105, mid, 104)])
    old, new = [z for z in compute_liquidity_detector(data).zones if z.kind == "BASE"]
    assert old.state == state
    assert new.construct == construct
    assert new.state == "ACTIVE" and new.confirmed_idx == 29
    assert new.structure_low == 99 and new.structure_high == max(101, top)


def test_partial_cross_reclaimed_next_bar_is_not_a_trap() -> None:
    data = bars([*BASE, BREAK, (100, 101, 98, 98.9), (98.9, 103, 98, 102)])
    result = compute_liquidity_detector(data)
    assert not result.trap_signal.any() and not result.double_trap_signal.any()
    assert result.zones[0].state == "MITIGATED"


def test_consolidation_after_trap_does_not_refresh() -> None:
    data = bars([*BASE, BREAK, (103, 104, 96, 97), *[(97, 98, 96, 97)] * 3, (97, 104, 96, 103)])
    result = compute_liquidity_detector(data)
    assert not result.double_trap_signal.any()
    assert result.trap_signal[21] == -1
    assert result.trap_signal[-1] == 1


def test_fresh_level_after_four_new_visits_at_chopped_base() -> None:
    data = bars([*BASE, BREAK, *BASE[:4], BREAK])
    result = compute_liquidity_detector(data)
    old, fresh = result.zones
    assert old.state == "CHOPPED"
    assert fresh.state == "ACTIVE"
    assert (fresh.start_idx, fresh.end_idx, fresh.confirmed_idx) == (21, 24, 25)
    for end in range(1, len(data) + 1):
        pref = compute_liquidity_detector(data.slice_prefix(end))
        assert pref.first_touch_events == tuple(
            e for e in result.first_touch_events if e.bar_idx < end
        )
        assert np.array_equal(pref.active_bull_count, result.active_bull_count[:end])
        assert np.array_equal(pref.mitigated_signal, result.mitigated_signal[:end])


def test_eight_bar_range_does_not_require_a_tenth_bar() -> None:
    middle: Bar = (100, 100.6, 99.4, 100)
    data = bars(
        [(100, 101.1, 99.9, 100), middle, middle, BASE[1], middle, BASE[0], middle, BASE[1], BREAK]
    )
    (zone,) = compute_liquidity_detector(data).zones
    assert (zone.start_idx, zone.end_idx, zone.touches) == (0, 7, 4)


def test_volume_is_weighted_by_overlap_and_flat_candles_keep_their_row() -> None:
    from pt_platform.indicators.accumulation import Accumulation, fixed_range_poc

    data = bars([(1.5, 2.1, 1.5, 2), (2.5, 2.5, 2.5, 2.5), (3, 4, 0, 3)])
    box = Accumulation(0, 2, 0, 4, 4)
    data.volume[:] = [6, 2, 4]
    # The four rows receive 1, 6, 4 and 1. A uniform split over bins would favour 2.5.
    assert fixed_range_poc(data, box, rows=4) == 1.5
    data.volume[1] = 5
    assert fixed_range_poc(data, box, rows=4) == 2.5
