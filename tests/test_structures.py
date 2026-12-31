"""Causal swing, fixed-range volume and liquidity lifecycle regressions."""

from pathlib import Path

import numpy as np
import pytest

from pt_platform.core.types import TF_MS
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    compute_liquidity_detector,
)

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
    # L, H, HL, HH establishes the uptrend. Another HL, HH adds a second
    # protected wick. A subsequent lower high can only arm the early break.
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 36
    seq[3] = (96, 100, 90, 94)
    seq[7] = (102, 105, 100, 104)
    seq[11] = (97, 100, 92, 94)
    seq[15] = (102, 108, 100, 104)
    seq[19] = (99, 100, 96, 98)
    seq[23] = (101, 106 if early else 110, 100, 102)
    seq[27:32] = [
        (99, 100, 94, 95),
        (95, 96, 92, 93),
        (93, 94, 90, 91),
        (91, 92, 88, 89),
        (89, 90, 86, 87),
    ]
    if mirror:
        seq = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in seq]
    data = bars(seq)
    result = compute_liquidity_detector(data, tf="4h")
    assert not result.pp_signal[:29].any()
    assert result.pp_signal[29] == (1 if mirror else -1)
    zone = next(z for z in result.zones if z.kind == "PP")
    proof = zone.break_origin
    assert proof and proof.tf == "4h"
    assert proof.previous_extreme_ms == 15
    assert (proof.protected_pivot_ms, proof.leg_extreme_ms) == (19, 23)
    assert (proof.armed_ms, proof.first_body_ms, proof.final_body_ms) == (26, 28, 29)
    assert proof.protected_pivot_ms == zone.start_ts and proof.final_body_ms == zone.confirmed_ts
    closed = compute_liquidity_detector(data.slice_prefix(30), tf="4h")
    assert closed.zones[-1].break_origin == proof
    lost = compute_liquidity_detector(data.slice_prefix(33), tf="4h")
    old = next(z for z in lost.zones if z.zone_id == zone.zone_id)
    assert old.state == "INVALIDATED" and old.break_origin == proof
    assert old.swept_ts == 32
    assert zone.start_idx == 19
    assert (zone.bottom, zone.top) == ((102, 104) if mirror else (96, 98))
    assert zone.construct == ("PP_EARLY" if early else "PP_TRUE")
    assert sum(z.construct == "PP_TRUE" for z in result.zones) == 1
    if not early:
        from pt_platform.strategies.profile_strategy import structural_stop

        assert structural_stop(zone) == pytest.approx(87.9 if mirror else 112.1)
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
    assert result.wick_poke_signal[-1] == 1
    assert result.zones[0].state == "MITIGATED"


def native_result(data: OHLCVArrays) -> LiquidityDetectorResult:
    data.open_ts[:] = np.arange(len(data)) * TF_MS["1h"]
    return compute_liquidity_detector(data, tf="1h")


def test_two_crossings_without_deeper_level_restore_role_but_not_freshness() -> None:
    data = bars([*BASE, BREAK, (103, 104, 96, 97), (97, 104, 96, 103), (103, 104, 100, 102)])
    result = native_result(data)
    assert result.trap_signal[21] == -1
    assert result.double_trap_signal[22] == 1 and result.trap_signal[22] == 0
    assert result.zones[0].certified_pair and not result.zones[0].entry_fresh
    assert result.zones[0].direction == "BULL" and result.zones[0].state == "DOUBLE_TRAP"
    assert not result.first_touch_events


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
        (101.0, 102.5, "BASE_PLUS_BASE", "ACTIVE"),
        (100.65, 102.0, "BASE_ON_BASE", "MITIGATED"),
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


def test_outside_hold_does_not_expire_opposite_pass_evidence() -> None:
    data = bars([*BASE, BREAK, (103, 104, 96, 97), *[(97, 98, 96, 97)] * 3, (97, 104, 96, 103)])
    result = native_result(data)
    assert result.double_trap_signal[-1] == 1
    assert result.trap_signal[21] == -1 and result.trap_signal[-1] == 0
    assert result.zones[0].certified_pair and not result.zones[0].entry_fresh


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


def test_wld_hourly_continuation_is_not_a_reversal() -> None:
    # WLD/USDT:USDT hourly, 2026-12-16 08 UTC. The rally takes 0.2034.
    data = bars(
        [
            (0.1882, 0.1899, 0.1879, 0.1889),
            (0.1889, 0.1893, 0.1844, 0.1865),
            (0.1865, 0.189, 0.1863, 0.1879),
            (0.1878, 0.189, 0.1861, 0.1863),
            (0.1863, 0.1886, 0.1852, 0.187),
            (0.187, 0.1886, 0.1869, 0.1886),
            (0.1886, 0.1889, 0.1853, 0.1864),
            (0.1864, 0.1874, 0.1847, 0.1849),
            (0.1848, 0.193, 0.1819, 0.1924),
            (0.1924, 0.2007, 0.1917, 0.1999),
            (0.1999, 0.2034, 0.1955, 0.2003),
            (0.2003, 0.202, 0.191, 0.1917),
            (0.1916, 0.1925, 0.1898, 0.1915),
            (0.1915, 0.1916, 0.1866, 0.1886),
            (0.1885, 0.1921, 0.1884, 0.1905),
            (0.1904, 0.1927, 0.1899, 0.1917),
            (0.1916, 0.1935, 0.1903, 0.1909),
            (0.1908, 0.1942, 0.1898, 0.1941),
            (0.194, 0.1955, 0.1932, 0.1937),
            (0.1937, 0.1948, 0.1931, 0.1944),
            (0.1944, 0.196, 0.1943, 0.1953),
            (0.1954, 0.1966, 0.195, 0.1958),
            (0.1958, 0.2005, 0.1954, 0.1984),
            (0.1984, 0.2003, 0.1983, 0.1993),
            (0.1993, 0.2009, 0.1983, 0.2003),
            (0.2003, 0.2021, 0.1988, 0.2015),
            (0.2015, 0.2096, 0.2014, 0.2036),
            (0.2037, 0.2065, 0.2025, 0.2045),
            (0.2045, 0.2078, 0.2036, 0.207),
            (0.2071, 0.216, 0.2071, 0.2131),
            (0.2132, 0.2289, 0.2126, 0.2262),
            (0.2263, 0.2393, 0.2224, 0.2369),
        ]
    )
    assert not compute_liquidity_detector(data).pp_signal.any()


def test_range_without_prior_trend_cannot_arm_pp() -> None:
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 24
    seq[4] = (102, 105, 100, 104)
    seq[9] = (99, 100, 96, 98)
    seq[14] = (101, 105, 100, 102)
    seq[18:21] = [(99, 100, 94, 95), (95, 96, 92, 93), (93, 94, 90, 91)]
    assert not compute_liquidity_detector(bars(seq)).pp_signal.any()


def test_base_starts_on_first_visit_and_counts_spike_in_profile() -> None:
    neutral: Bar = (100, 100.2, 99.8, 100)
    data = bars(
        [neutral] * 3 + [*BASE[:4], (100, 102.5, 99.9, 100), *BASE[1:4], (100, 106, 100, 105)]
    )
    (zone,) = compute_liquidity_detector(data).zones
    assert (zone.start_idx, zone.end_idx, zone.top, zone.bottom) == (3, 10, 102.5, 99)
    assert zone.val is not None and zone.vah is not None
    assert zone.bottom <= zone.val <= zone.poc <= zone.vah <= zone.top


def test_value_area_expands_from_peak_to_seventy_percent() -> None:
    from pt_platform.indicators.accumulation import Accumulation, fixed_range_profile

    data = bars([(x, x, x, x) for x in (0.5, 1.5, 2.5, 3.5)])
    data.volume[:] = [1, 4, 3, 2]
    result = fixed_range_profile(data, Accumulation(0, 3, 0, 4, 4), rows=4)
    assert result is not None
    assert (result.poc, result.val, result.vah) == (1.5, 1, 3)


def test_small_reaction_is_not_mitigation_and_gap_is_not_traversal() -> None:
    data = bars([*BASE, BREAK, (102, 103, 100.9, 101.1), (97, 98, 96, 97), (97, 98, 96, 96.5)])
    result = compute_liquidity_detector(data)
    assert not result.mitigated_signal.any()
    assert not result.trap_signal.any()


@pytest.mark.parametrize("mirror", [True, False])
def test_pp_body_reentry_invalidates_instead_of_flipping(mirror: bool) -> None:
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 30
    seq[3] = (96, 100, 90, 94)
    seq[7] = (102, 105, 100, 104)
    seq[11] = (97, 100, 92, 94)
    seq[15] = (102, 108, 100, 104)
    seq[19] = (99, 100, 96, 98)
    seq[23] = (101, 110, 100, 102)
    seq[27:] = [(99, 100, 94, 95), (95, 96, 92, 93), (93, 94, 90, 91)]
    seq.extend([(91, 99, 90, 95), (95, 101, 94, 100)])
    if mirror:
        seq = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in seq]
    data = bars(seq)
    before = compute_liquidity_detector(data.slice_prefix(31))
    assert next(z for z in before.zones if z.kind == "PP").state == "ACTIVE"
    after = compute_liquidity_detector(data)
    pp = next(z for z in after.zones if z.kind == "PP")
    assert pp.state == "INVALIDATED" and pp.swept_idx == 31
    assert not after.trap_signal[-1]


def test_third_visit_requires_separate_half_range_pullback() -> None:
    from pt_platform.indicators.accumulation import find_accumulation

    highs = [101, 99.4, 101, 100.9]
    assert find_accumulation(highs, [100.8, 99, 100.8, 100.01], 4, 1) is None
    assert find_accumulation(highs, [100.8, 99, 100.8, 100], 4, 1)


def test_value_area_reaction_without_poc_is_spent() -> None:
    original = compute_liquidity_detector(bars([*BASE, BREAK])).zones[0]
    assert original.vah is not None
    low = (original.vah + original.poc) / 2
    assert original.poc < low < original.vah
    result = compute_liquidity_detector(bars([*BASE, BREAK, (102, 105, low, 104)]))
    assert result.zones[0].state == "MITIGATED"


@pytest.mark.parametrize("single", [True, False])
def test_squeeze_consumes_deeper_base_and_preserves_intermediate(single: bool) -> None:
    upper = [(o + 4, h + 4, low + 4, c + 4) for o, h, low, c in BASE]
    squeeze: list[Bar] = (
        [(107, 108, 100, 107)] if single else [(107, 108, 100, 102), (102, 108, 102, 107)]
    )
    data = bars([*BASE, BREAK, *upper, (104, 108, 104, 107), *squeeze])
    result = native_result(data)
    deep, near = [z for z in result.zones if z.kind == "BASE"]
    assert deep.state == "MITIGATED"
    assert isinstance(deep.swept_ts, int) and deep.swept_ts == data.open_ts[-1]
    assert near.direction == "BULL" and not near.entry_fresh
    assert near.state == ("MITIGATED" if single else "DOUBLE_TRAP")
    assert near.first_touch_idx is not None and result.double_trap_signal[-1] == int(not single)


def test_squeeze_consumes_deep_zone_before_independent_reaction() -> None:
    narrow = [(101.2, 101.3, 101.19, 101.2), (101.2, 101.21, 101.1, 101.2)] * 10
    data = bars([*BASE, BREAK, *narrow, (101.2, 110, 101.2, 107), (107, 108, 100, 101.31)])
    result = compute_liquidity_detector(data)
    deep, near = [z for z in result.zones if z.kind == "BASE"]
    assert near.state == "MITIGATED" and deep.state == "MITIGATED"
    assert not near.entry_fresh and not result.double_trap_signal.any()
    assert not result.first_touch_events and not result.trap_signal[-1]
    assert not result.wick_poke_signal[-1]
    assert isinstance(deep.swept_ts, int) and deep.swept_ts == data.open_ts[-1]


def test_wide_forming_range_suppresses_internal_break() -> None:
    from pt_platform.indicators.liquidity_detector import current_accumulation
    from pt_platform.indicators.swing_breaks import confirmed_breaks

    first = [95, 96, 98, 100, 102, 104, 105, 104, 102, 100, 98, 96]
    second = [95, 97, 99, 101, 103, 105, 104, 102, 100, 98, 97, 99, 101, 104, 106, 102]
    seq: list[Bar] = [(x, x + 0.5, x - 0.5, x) for x in first + second]
    seq.extend([(98, 99, 97, 98), (96, 97, 95, 95.5), (96, 97, 95, 95.5)])
    data = bars(seq)
    box = current_accumulation(data)
    assert box and box.start_idx == 0 and box.top - box.bottom == 12
    assert list(confirmed_breaks(data))
    assert not compute_liquidity_detector(data).pp_signal.any()


@pytest.mark.parametrize("mirror", [False, True])
def test_point_pp_uses_whole_wave_and_requires_atr_reaction(mirror: bool) -> None:
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 19
    seq[3] = (96, 100, 90, 94)
    seq[7] = (102, 105, 100, 104)
    seq[11] = (96, 100, 96, 98)
    seq[15] = (102, 108, 100, 104)
    seq.extend([(95, 112, 93, 94), (94, 95, 92, 93), (94, 96, 93, 95.99)])
    if mirror:
        seq = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in seq]
    data = bars(seq)
    full = compute_liquidity_detector(data)
    assert full.pp_signal[20] == (1 if mirror else -1)
    for end in (21, 22):
        result = compute_liquidity_detector(data.slice_prefix(end))
        np.testing.assert_array_equal(result.pp_signal, full.pp_signal[:end])
        pp = next(z for z in result.zones if z.construct == "PP_TRUE")
        assert pp.bottom == pp.top == (104 if mirror else 96)
        assert (pp.structure_low if mirror else pp.structure_high) == (88 if mirror else 112)
        assert pp.state == "ACTIVE"


def test_macro_registered_before_simultaneous_micro_break() -> None:
    broad = [(x, x + 0.5, x - 0.5, x) for x in [*range(94, 107), *range(105, 94, -1)] * 2]
    data = bars([*broad, *BASE[:6], (100, 111, 100, 110)])
    parent, child = compute_liquidity_detector(data, tf="4h").zones
    assert parent.construct == "RANGE_BOX" and parent.start_idx == 0
    assert child.construct == "BASE_IN_BASE" and child.start_idx == len(broad)
    assert (child.structure_low, child.structure_high) == (parent.bottom, parent.top)


def test_nested_base_after_thirty_bars() -> None:
    wait: list[Bar] = [(104, 105, 103, 104)] * 30
    inner: list[Bar] = [(100, 100.5, 100, 100), (100, 100, 99.5, 100)] * 4
    data = bars([*BASE, BREAK, *wait, *inner, BREAK])
    parent, child = compute_liquidity_detector(data, tf="1h").zones
    assert child.start_idx - parent.confirmed_idx > 30
    assert child.construct == "BASE_IN_BASE"
    assert (child.structure_low, child.structure_high) == (99, 101)


def test_two_bar_return_can_close_inside_l1_before_reclaim() -> None:
    upper = [(o + 4, h + 4, low + 4, c + 4) for o, h, low, c in BASE]
    data = bars(
        [
            *BASE,
            BREAK,
            *upper,
            (104, 108, 104, 107),
            (107, 108, 100, 102),
            (102, 104, 102, 104),
            (104, 108, 103, 107),
        ]
    )
    result = native_result(data)
    deep, near = [z for z in result.zones if z.kind == "BASE"]
    assert deep.state == "MITIGATED"
    assert near.state == "MITIGATED" and not near.entry_fresh
    assert near.history and near.history.inner_close_ms is not None
    assert near.first_touch_idx is not None and result.double_trap_signal[-1] == 0


def test_macro_height_ceiling_and_min_width_inside_cluster() -> None:
    from pt_platform.indicators.accumulation import find_accumulation

    # Macro window (width > 22) must enforce 6.0 * atr ceiling even with exit_close set.
    wide_hi = [110.0, 90.5] * 25
    wide_lo = [109.5, 90.0] * 25
    assert find_accumulation(wide_hi, wide_lo, 50, 1.0, exit_close=112.0) is None
    assert find_accumulation(wide_hi, wide_lo, 50, 4.0, exit_close=114.0) is not None

    # Four-bar inside cluster (1 wide bar + 3 tight inner bars) must not collapse via trimming.
    in_hi = [103.0, 100.2, 100.1, 100.2]
    in_lo = [97.0, 99.8, 99.9, 99.8]
    assert find_accumulation(in_hi, in_lo, 4, 3.0) is None


def test_compact_hourly_exit_never_closes_inside_zone_bounds() -> None:
    # Isolated wicks remain in structure_low/structure_high and FRVP, while [bottom, top]
    # excludes the confirmed close so INSIDE_STRUCTURE cannot fire on confirmation.
    seq: list[Bar] = [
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
        (44596.5, 44810.0, 44418.2, 44790.0),
        (44519.9, 44577.8, 44240.0, 44260.0),
    ]
    data = bars(seq)
    result = compute_liquidity_detector(data, tf="1h")
    for z in result.zones:
        if z.kind == "PP":
            continue
        c = float(data.close[z.confirmed_idx])
        assert (c > z.top) if z.direction == "BULL" else (c < z.bottom)
        assert z.bottom <= z.poc <= z.top
    late = result.zones[-1]
    assert late.confirmed_idx == 29
    assert late.structure_low == 44160.4 and late.structure_high == 45248.0
    for end in range(1, len(data) + 1):
        pref = compute_liquidity_detector(data.slice_prefix(end), tf="1h")
        assert np.array_equal(pref.active_bull_count, result.active_bull_count[:end])
        assert np.array_equal(pref.active_bear_count, result.active_bear_count[:end])
        assert np.array_equal(pref.pp_signal, result.pp_signal[:end])
        assert np.array_equal(pref.trap_signal, result.trap_signal[:end])
        assert np.array_equal(pref.double_trap_signal, result.double_trap_signal[:end])
        assert np.array_equal(pref.mitigated_signal, result.mitigated_signal[:end])
        assert np.array_equal(pref.wick_poke_signal, result.wick_poke_signal[:end])
        expected_ids = [
            (z.confirmed_idx, z.kind, z.bottom, z.top, z.poc, z.structure_low, z.structure_high)
            for z in result.zones
            if z.confirmed_idx < end
        ]
        actual_ids = [
            (z.confirmed_idx, z.kind, z.bottom, z.top, z.poc, z.structure_low, z.structure_high)
            for z in pref.zones
        ]
        assert actual_ids == expected_ids


def test_multi_bar_cross_flips_but_unproven_return_stays_spent() -> None:
    # Multi-bar crossing past far VA edge without reaction flips BULL -> BEAR TRAP.
    data = bars(
        [
            *BASE,
            BREAK,
            (101.5, 102.0, 99.6, 99.8),
            (99.8, 99.9, 98.4, 98.6),
            (98.6, 98.8, 97.5, 97.8),
        ]
    )
    res = native_result(data)
    z = res.zones[0]
    assert z.state == "TRAP"
    assert z.direction == "BEAR"
    assert z.original_direction == "BULL"
    assert z.trap_idx == 23
    assert res.trap_signal[23] == -1
    for end in range(1, len(data) + 1):
        pref = native_result(data.slice_prefix(end))
        assert np.array_equal(pref.trap_signal, res.trap_signal[:end])

    # The first move starts inside. L2 alone cannot prove the order of both passages.
    upper = [(o + 4, h + 4, low + 4, c + 4) for o, h, low, c in BASE]
    sq_data = bars(
        [
            *BASE,
            BREAK,
            *upper,
            (104, 108, 104, 107),
            (104.5, 104.8, 102.4, 102.6),
            (102.6, 102.8, 101.8, 102.0),
            (102.0, 108.0, 100.0, 107.0),
        ]
    )
    sq_res = native_result(sq_data)
    deep, near = [x for x in sq_res.zones if x.kind == "BASE"]
    assert deep.state == "MITIGATED"
    assert near.state == "MITIGATED" and near.direction == "BULL"
    assert near.history and near.history.pair == "UNKNOWN" and not near.entry_fresh
    assert sq_res.double_trap_signal[-1] == 0
    for end in range(1, len(sq_data) + 1):
        sq_pref = native_result(sq_data.slice_prefix(end))
        assert np.array_equal(sq_pref.trap_signal, sq_res.trap_signal[:end])
        assert np.array_equal(sq_pref.double_trap_signal, sq_res.double_trap_signal[:end])


def test_rapid_v_reversal_arms_second_pp_without_clearing_all_pivots() -> None:
    from pt_platform.indicators.swing_breaks import confirmed_breaks

    # Uptrend L(3), H(7), HL(11), HH(15) breaks down at 19..20 (BEAR PP),
    # then rapid V-bottom LL(23), LH(27), LL2(31) arms BULL PP on LH(27) without
    # waiting for 4 brand-new pivots.
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 39
    for idx in range(21, 35):
        seq[idx] = (88, 90, 86, 88)
    seq[3] = (96, 100, 90, 94)
    seq[7] = (102, 105, 100, 104)
    seq[11] = (97, 100, 92, 94)
    seq[15] = (102, 108, 100, 104)
    seq[19:21] = [(91, 91.5, 90, 90.5), (90.5, 91, 89, 90)]
    seq[23] = (86, 89, 82, 85)
    seq[27] = (95, 98, 93, 96)
    seq[31] = (84, 86, 78, 80)
    seq[35:37] = [(99, 101, 98.5, 100), (100, 102, 99, 101)]
    data = bars(seq)
    events = list(confirmed_breaks(data))
    assert len(events) == 2
    assert (events[0][0], events[0][1].bull, events[0][1].pivot) == (20, False, 11)
    assert (events[1][0], events[1][1].bull, events[1][1].pivot) == (36, True, 27)
    for cut in range(1, len(data) + 1):
        assert list(confirmed_breaks(data.slice_prefix(cut))) == [
            (t, b) for t, b in events if t < cut
        ]


def test_two_bar_double_trap_preserves_base_plus_base_bounds_and_causality() -> None:
    # Deep BULL base around [90, 92], parent BULL base [99, 101], child BASE_PLUS_BASE [101.2, 103]
    deep_seq: list[Bar] = [(o - 9.0, h - 9.0, low - 9.0, c - 9.0) for o, h, low, c in BASE]
    deep_break: Bar = (91.5, 101.0, 91.5, 100.2)
    parent_seq: list[Bar] = list(BASE)
    parent_break: Bar = (100.5, 102.5, 100.4, 102.2)
    child_seq: list[Bar] = [(o + 2.2, h + 2.0, low + 2.2, c + 2.0) for o, h, low, c in BASE]
    child_break: Bar = (102.8, 105.0, 102.7, 104.5)
    prefix: list[Bar] = [*deep_seq, deep_break, *parent_seq, parent_break, *child_seq, child_break]

    # A one-bar squeeze cannot certify an alternating pair.
    one_bar = bars([*prefix, (104.0, 105.5, 91.0, 104.5)])
    res_1 = native_result(one_bar)
    dt_1 = next(
        z for z in res_1.zones if z.state == "MITIGATED" and z.construct == "BASE_PLUS_BASE"
    )
    assert dt_1.direction == "BULL" and not res_1.double_trap_signal.any()
    assert (dt_1.structure_low, dt_1.structure_high) == (99.0, 103.0)

    # 2-bar TRAP -> DOUBLE_TRAP across two closed candles
    two_bar = bars(
        [
            *prefix,
            (103.8, 104.0, 98.5, 98.7),
            (98.7, 105.5, 91.0, 104.5),
        ]
    )
    mid_res = native_result(two_bar.slice_prefix(len(prefix) + 1))
    mid_trap = next(z for z in mid_res.zones if z.construct == "BASE_PLUS_BASE")
    assert mid_trap.state == "TRAP" and mid_trap.structure_low is None

    res_2 = native_result(two_bar)
    dt_2 = next(
        z for z in res_2.zones if z.state == "DOUBLE_TRAP" and z.construct == "BASE_PLUS_BASE"
    )
    assert dt_2.direction == "BULL"
    assert (dt_2.structure_low, dt_2.structure_high) == (dt_1.structure_low, dt_1.structure_high)

    for end in range(1, len(two_bar) + 1):
        pref = native_result(two_bar.slice_prefix(end))
        assert np.array_equal(pref.trap_signal, res_2.trap_signal[:end])
        assert np.array_equal(pref.double_trap_signal, res_2.double_trap_signal[:end])


def test_stage_a_potential_vs_stage_b_confirmed_range_and_double_top() -> None:
    from pt_platform.indicators.accumulation import find_accumulation

    # Warmup (20 bars ending above 102 so warmup cannot merge with the [99, 101] range)
    warmup: list[Bar] = [
        (114.0 - 0.6 * i, 114.5 - 0.6 * i, 113.5 - 0.6 * i, 113.6 - 0.6 * i)
        for i in range(20)
    ]

    # 1. Clean 4+ point horizontal base (7 bars) + breakout -> Stage A & B & ACTIVE_POC
    base4: list[Bar] = [
        (100.0, 100.2, 99.0, 99.8),
        (99.8, 101.0, 99.6, 100.4),
        (100.4, 100.5, 99.0, 99.9),
        (99.9, 101.0, 99.5, 100.2),
        (100.2, 100.3, 99.05, 99.9),
        (99.9, 100.95, 99.6, 100.5),
        (100.5, 100.6, 99.1, 100.1),
    ]
    pos_bars = bars([*warmup, *base4, (100.5, 104.2, 100.3, 103.8)])
    hi_p, lo_p = pos_bars.high.tolist(), pos_bars.low.tolist()
    acc_b = find_accumulation(hi_p, lo_p, len(pos_bars) - 1, 1.0, min_touches=4, exit_close=103.8)
    assert acc_b is not None and acc_b.stage == "CONFIRMED_RANGE" and acc_b.touches >= 4
    pos_res = compute_liquidity_detector(pos_bars)
    assert any(z.kind == "BASE" and z.state == "ACTIVE" and z.touches >= 4 for z in pos_res.zones)

    # 2. Negative PT-CANON-01 counterexample: 3 points + >=50% pullback, NO 4th boundary touch
    # L(99.0) -> H(101.0) -> L(99.1) + >=50% pullback to 100.1, then immediate breakout
    three_pt: list[Bar] = [
        (100.0, 100.2, 99.0, 99.5),
        (99.5, 101.0, 99.4, 100.6),
        (100.6, 100.7, 99.1, 99.4),
        (99.4, 100.3, 99.3, 100.2),
    ]
    neg3_bars = bars([*warmup, *three_pt, (100.2, 104.5, 100.1, 104.0)])
    hi_3, lo_3 = neg3_bars.high.tolist(), neg3_bars.low.tolist()
    acc_a = find_accumulation(
        hi_3, lo_3, len(neg3_bars) - 1, 1.0, floor=len(warmup), min_touches=3, exit_close=104.0
    )
    assert acc_a is not None and acc_a.stage == "POTENTIAL_RANGE" and acc_a.touches == 3
    assert (
        find_accumulation(
            hi_3, lo_3, len(neg3_bars) - 1, 1.0, floor=len(warmup), min_touches=4, exit_close=104.0
        )
        is None
    )
    neg3_res = compute_liquidity_detector(neg3_bars)
    assert not [z for z in neg3_res.zones if z.kind != "PP"]

    # 3. Negative: Double top (M-shape with mid higher low) -> NOT 4 horizontal edge touches
    double_top: list[Bar] = [
        (99.5, 99.8, 98.5, 99.2),
        (99.2, 101.0, 99.1, 100.7),
        (100.7, 100.8, 99.8, 100.1),  # higher low in middle, stays far from 98.5
        (100.1, 101.0, 100.0, 100.8),
    ]
    m_bars = bars([*warmup, *double_top, (100.5, 100.6, 97.0, 97.4)])
    m_res = compute_liquidity_detector(m_bars)
    assert not [z for z in m_res.zones if z.kind != "PP"]


def test_anti_drift_horizontality_preserves_single_wick_outlier_and_flags_expanded() -> None:
    from pt_platform.indicators.accumulation import find_accumulation

    warmup: list[Bar] = [(100.0, 100.6, 99.4, 100.0)] * 20
    # Negative: ascending directional drift zigzag (lows & highs step up monotonically)
    drift_up: list[Bar] = [
        (99.0, 99.9, 98.2, 99.5),
        (99.5, 100.5, 98.7, 99.2),
        (99.2, 100.2, 99.0, 100.0),
        (100.0, 101.2, 99.5, 100.2),
        (100.2, 101.4, 99.9, 101.0),
        (101.0, 102.0, 100.4, 100.9),
        (100.9, 102.2, 100.8, 101.6),
        (101.6, 102.8, 101.3, 102.1),
    ]
    up_bars = bars([*warmup, *drift_up, (102.1, 106.0, 102.0, 105.5)])
    hi_u, lo_u = up_bars.high.tolist(), up_bars.low.tolist()
    assert (
        find_accumulation(
            hi_u, lo_u, len(up_bars) - 1, 2.5, floor=len(warmup), min_touches=3, exit_close=105.5
        )
        is None
    )
    assert not [z for z in compute_liquidity_detector(up_bars).zones if z.kind != "PP"]

    # Negative: descending directional drift
    drift_dn: list[Bar] = [(200 - o, 200 - lo, 200 - h, 200 - c) for o, h, lo, c in drift_up]
    dn_bars = bars([*[(100.0, 100.6, 99.4, 100.0)] * 20, *drift_dn, (97.9, 98.0, 94.0, 94.5)])
    assert (
        find_accumulation(
            dn_bars.high.tolist(), dn_bars.low.tolist(), len(dn_bars) - 1, 2.5,
            floor=20, min_touches=3, exit_close=94.5,
        )
        is None
    )

    # Positive: clean horizontal 4+ point base with 1 extreme outlier wick preserved (expanded)
    base_wick: list[Bar] = [
        (100.0, 100.2, 99.0, 99.8),
        (99.8, 101.0, 99.6, 100.4),
        (100.4, 100.5, 99.0, 99.9),
        (99.9, 100.9, 97.0, 100.2),   # single outlier wick down to 97.0
        (100.2, 101.0, 99.1, 100.1),
        (100.1, 100.3, 99.0, 99.9),
        (99.9, 101.0, 99.5, 100.4),
    ]
    wick_bars = bars([*warmup, *base_wick, (100.5, 105.0, 100.4, 104.5)])
    acc_w = find_accumulation(
        wick_bars.high.tolist(), wick_bars.low.tolist(), len(wick_bars) - 1, 2.0,
        floor=len(warmup), min_touches=4, exit_close=104.5,
    )
    assert acc_w is not None and acc_w.stage == "CONFIRMED_RANGE" and acc_w.expanded is True
    w_res = compute_liquidity_detector(wick_bars)
    assert any(z.kind == "BASE" and z.direction == "BULL" and z.touches >= 4 for z in w_res.zones)


def test_liquidity_detector_prefix_causality_and_500_bar_shift_invariance() -> None:
    n = 650
    tf_ms = TF_MS["1h"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    close_ts = open_ts + tf_ms - 1
    o = np.full(n, 100.0, dtype=np.float64)
    c = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 100.6, dtype=np.float64)
    lo = np.full(n, 99.4, dtype=np.float64)
    v = np.full(n, 1000.0, dtype=np.float64)

    # Plant clean 4+ touch horizontal bases at bar clusters 60, 260, 460
    for start_bar, lvl in ((60, 100.0), (260, 110.0), (460, 120.0)):
        for j in range(10):
            idx = start_bar + j
            o[idx], c[idx] = lvl, lvl + (0.2 if j % 2 else -0.2)
            h[idx] = lvl + (1.0 if j % 2 == 0 else 0.3)
            lo[idx] = lvl - (0.3 if j % 2 == 0 else 1.0)
        # Displacement breakout + hover well clear
        b = start_bar + 10
        o[b], h[b], lo[b], c[b], v[b] = lvl, lvl + 5.5, lvl - 0.1, lvl + 5.0, 4000.0
        for j in range(b + 1, min(b + 40, n)):
            o[j], h[j], lo[j], c[j] = lvl + 5.0, lvl + 5.4, lvl + 4.6, lvl + 5.1

    full = OHLCVArrays(
        open_ts=open_ts, close_ts=close_ts, open=o, high=h, low=lo, close=c,
        volume=v, quote_volume=v * c, taker_buy_quote_volume=v * c * 0.55,
    )
    full_res = compute_liquidity_detector(full, symbol="TEST", tf="1h")

    # 1. Exact prefix causality
    for t in (150, 320, 500, 649):
        pref_res = compute_liquidity_detector(full.slice_prefix(t + 1), symbol="TEST", tf="1h")
        assert np.array_equal(pref_res.pp_signal, full_res.pp_signal[: t + 1])
        assert np.array_equal(pref_res.trap_signal, full_res.trap_signal[: t + 1])
        assert np.array_equal(pref_res.double_trap_signal, full_res.double_trap_signal[: t + 1])
        assert np.array_equal(pref_res.mitigated_signal, full_res.mitigated_signal[: t + 1])
        assert np.array_equal(pref_res.active_bull_count, full_res.active_bull_count[: t + 1])
        assert np.array_equal(pref_res.active_bear_count, full_res.active_bear_count[: t + 1])

    # 2. 500-bar sliding-window shift invariance when early bars (0..149) drop out
    k, end = 150, 650
    shifted = OHLCVArrays(
        open_ts=open_ts[k:end],
        close_ts=close_ts[k:end],
        open=o[k:end],
        high=h[k:end],
        low=lo[k:end],
        close=c[k:end],
        volume=v[k:end],
        quote_volume=(v * c)[k:end],
        taker_buy_quote_volume=(v * c * 0.55)[k:end],
    )
    shifted_res = compute_liquidity_detector(shifted, symbol="TEST", tf="1h")
    cutoff_ts = int(open_ts[300])  # well past ATR warmup after shift
    full_post = [
        (z.kind, z.direction, round(z.top, 6), round(z.bottom, 6), round(z.poc, 6))
        for z in full_res.zones
        if z.confirmed_ts >= cutoff_ts
    ]
    shifted_post = [
        (z.kind, z.direction, round(z.top, 6), round(z.bottom, 6), round(z.poc, 6))
        for z in shifted_res.zones
        if z.confirmed_ts >= cutoff_ts
    ]
    assert shifted_post and shifted_post == full_post


def test_frvp_pt_canon_03_va_stop_rule_35_40_25() -> None:
    from pt_platform.indicators.accumulation import Accumulation, fixed_range_profile

    data = bars([(0.5, 0.5, 0.5, 0.5), (1.5, 1.5, 1.5, 1.5), (2.5, 2.5, 2.5, 2.5)])
    data.volume[:] = [35.0, 40.0, 25.0]
    profile = fixed_range_profile(data, Accumulation(0, 2, 0.0, 3.0, 4), rows=3, native_tf="1h")
    assert profile is not None
    # POC bin (1.0..2.0) has 40 < 70; inclusive TV expansion adds higher neighbor (35 -> 75 >= 70)
    assert (profile.poc, profile.val, profile.vah) == (1.5, 0.0, 2.0)
    assert profile.volume_source_tf == "1h"


def test_frvp_whole_tick_grid_and_lower_tf_source_with_fallback(tmp_path: Path) -> None:
    from pt_platform.core.types import Candle
    from pt_platform.indicators.accumulation import Accumulation, fixed_range_profile
    from pt_platform.storage.db import DBWriter
    from pt_platform.storage.market_store import load_frvp_source_bars, write_candles
    from pt_platform.storage.schemas import MARKET_SCHEMA_SQL

    # 1. Whole-tick grid alignment (Ticks Per Row)
    tick = 0.05
    n = 12
    h_step = TF_MS["1h"]
    m5_step = TF_MS["5m"]
    open_ts = np.arange(n, dtype=np.int64) * h_step
    close_ts = open_ts + h_step - 1
    ones = np.ones(n, dtype=np.float64)
    bars_1h = OHLCVArrays(
        open_ts=open_ts,
        close_ts=close_ts,
        open=ones * 100.0,
        high=ones * 102.0,
        low=ones * 100.0,
        close=ones * 100.5,
        volume=ones * 100.0,
        quote_volume=ones * 10_000.0,
        taker_buy_quote_volume=ones * 5_000.0,
    )
    box = Accumulation(0, n - 1, 100.0, 102.0, 4)
    p_tick = fixed_range_profile(bars_1h, box, rows=64, tick_size=tick, native_tf="1h")
    assert p_tick is not None
    # Edges [100.0 .. 102.0] with 40 ticks -> 1 tick per row, exact tick alignment
    assert abs(p_tick.val / tick - round(p_tick.val / tick)) < 1e-9
    assert abs(p_tick.vah / tick - round(p_tick.vah / tick)) < 1e-9
    assert 100.0 <= p_tick.val <= p_tick.poc <= p_tick.vah <= 102.0

    # Non-tick-aligned box clamps endpoints safely inside [box.bottom, box.top]
    box_unaligned = Accumulation(0, n - 1, 100.02, 101.98, 4)
    p_unaligned = fixed_range_profile(
        bars_1h, box_unaligned, rows=64, tick_size=tick, native_tf="1h"
    )
    assert p_unaligned is not None
    assert 100.02 <= p_unaligned.val <= p_unaligned.poc <= p_unaligned.vah <= 101.98

    # 2. Lower-TF 5m bars concentrate volume at 100.25 vs uniform 1h midpoint 101.0
    m5_cnt = n * 12
    m5_open = np.arange(m5_cnt, dtype=np.int64) * m5_step
    m5_close = m5_open + m5_step - 1
    m5_lo = np.where((np.arange(m5_cnt) % 12) == 0, 100.1, 100.15)
    m5_hi = np.where((np.arange(m5_cnt) % 12) == 0, 100.4, 101.9)
    m5_vol = np.where((np.arange(m5_cnt) % 12) == 0, 10_000.0, 10.0)
    # Match native 1h volume sum (10_000 + 11 * 10 = 10_110) so F17 volume parity passes.
    bars_1h_matched = OHLCVArrays(
        open_ts=open_ts,
        close_ts=close_ts,
        open=bars_1h.open,
        high=bars_1h.high,
        low=bars_1h.low,
        close=bars_1h.close,
        volume=ones * 10_110.0,
        quote_volume=ones * 10_110.0 * 100.5,
        taker_buy_quote_volume=ones * 10_110.0 * 50.25,
    )
    bars_5m = OHLCVArrays(
        open_ts=m5_open,
        close_ts=m5_close,
        open=m5_lo,
        high=m5_hi,
        low=m5_lo,
        close=m5_hi,
        volume=m5_vol,
        quote_volume=m5_vol * m5_hi,
        taker_buy_quote_volume=m5_vol * m5_hi * 0.5,
    )
    p_ltf = fixed_range_profile(
        bars_1h_matched,
        box,
        rows=64,
        tick_size=tick,
        volume_bars=bars_5m,
        volume_source_tf="5m",
        native_tf="1h",
    )
    assert p_ltf is not None
    assert p_ltf.volume_source_tf == "5m"
    assert 100.1 <= p_ltf.poc <= 100.45
    # Regular omissions with matching endpoints and nearly equal volume.
    from dataclasses import replace

    native = replace(bars_1h.slice_prefix(5), open_ts=np.arange(5) * 900_000,
                     close_ts=np.arange(1, 6) * 900_000 - 1, volume=np.full(5, 20.0))
    sparse = replace(bars_5m.slice_prefix(8), open_ts=np.arange(8) * 600_000,
                     close_ts=np.arange(8) * 600_000 + 299_999, volume=np.full(8, 99 / 8))
    result = fixed_range_profile(
        native, Accumulation(0, 4, 100, 102, 4), volume_bars=sparse,
        volume_source_tf="5m", native_tf="15m",
    )
    assert result and result.volume_source_tf == "15m"


    # F17 counterexample: 1h volume 1110 vs 5m missing first bar (vol 1000) -> fallback to 1h.
    bars_1h_one = bars_1h_matched.slice_prefix(1)
    bars_1h_one.volume[:] = [1110.0]
    m5_miss_first = OHLCVArrays(
        open_ts=m5_open[1:12],
        close_ts=m5_close[1:12],
        open=m5_lo[1:12],
        high=m5_hi[1:12],
        low=m5_lo[1:12],
        close=m5_hi[1:12],
        volume=np.full(11, 10.0, dtype=np.float64),
        quote_volume=np.full(11, 1000.0, dtype=np.float64),
        taker_buy_quote_volume=np.full(11, 500.0, dtype=np.float64),
    )
    p_f17 = fixed_range_profile(
        bars_1h_one,
        Accumulation(0, 0, 100.0, 102.0, 4),
        rows=64,
        tick_size=tick,
        volume_bars=m5_miss_first,
        volume_source_tf="5m",
        native_tf="1h",
    )
    assert p_f17 is not None and p_f17.volume_source_tf == "1h"

    # F17 volume mismatch (>2%) with full edge coverage also falls back to native 1h.
    p_vol_mismatch = fixed_range_profile(
        bars_1h,
        box,
        rows=64,
        tick_size=tick,
        volume_bars=bars_5m,
        volume_source_tf="5m",
        native_tf="1h",
    )
    assert p_vol_mismatch is not None and p_vol_mismatch.volume_source_tf == "1h"

    # Incomplete 5m window transparently falls back to native 1h
    partial_5m = bars_5m.slice_prefix(10)
    p_fallback = fixed_range_profile(
        bars_1h,
        box,
        rows=64,
        tick_size=tick,
        volume_bars=partial_5m,
        volume_source_tf="5m",
        native_tf="1h",
    )
    assert p_fallback is not None and p_fallback.volume_source_tf == "1h"

    # 3. DB load_frvp_source_bars selects finest closed lower TF from market.db
    with DBWriter(tmp_path / "mkt.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        candles = [
            Candle(
                "BTC/USDT:USDT", "5m", int(m5_open[i]), int(m5_close[i]),
                float(m5_lo[i]), float(m5_hi[i]), float(m5_lo[i]), float(m5_hi[i]),
                float(m5_vol[i]), float(m5_vol[i] * 100), float(m5_vol[i] * 50), 1, True,
            )
            for i in range(m5_cnt)
        ]
        write_candles(writer, candles)
        loaded, src_tf = load_frvp_source_bars(
            writer, "BTC/USDT:USDT", "1h", min_open_ts=0, max_close_ts=int(close_ts[-1])
        )
        assert loaded is not None and src_tf == "5m" and len(loaded) == m5_cnt
        none_bars, fallback_tf = load_frvp_source_bars(
            writer, "BTC/USDT:USDT", "1d", min_open_ts=0, max_close_ts=int(close_ts[-1])
        )
        assert none_bars is None and fallback_tf == "1d"

        # Interior LTF gap falls back to native TF cleanly; 4h selects full-span 15m over short 5m.
        gapped_5m = OHLCVArrays(
            np.delete(m5_open, 12),
            np.delete(m5_lo, 12),
            np.delete(m5_hi, 12),
            np.delete(m5_lo, 12),
            np.delete(m5_hi, 12),
            np.delete(m5_vol, 12),
            np.delete(m5_vol * 100, 12),
            np.delete(m5_vol * 50, 12),
            close_ts=np.delete(m5_close, 12),
        )
        p_gap = fixed_range_profile(
            bars_1h, box, rows=64, tick_size=tick, volume_bars=gapped_5m,
            volume_source_tf="5m", native_tf="1h",
        )
        assert p_gap is not None and p_gap.volume_source_tf == "1h"

        m15_ms = TF_MS["15m"]
        m15_open = np.arange(0, int(close_ts[-1]), m15_ms, dtype=np.int64)
        c15 = [
            Candle(
                "ETH/USDT:USDT", "15m", int(t), int(t + m15_ms - 1),
                100.0, 101.0, 99.0, 100.5, 50.0, 5000.0, 2500.0, 1, True,
            )
            for t in m15_open
        ]
        # Short 5m tail covering only the last 3 bars while 15m covers the full 10h span
        c5_short = [
            Candle(
                "ETH/USDT:USDT", "5m", int(t), int(t + m5_step - 1),
                100.0, 101.0, 99.0, 100.5, 20.0, 2000.0, 1000.0, 1, True,
            )
            for t in m5_open[-3:]
        ]
        write_candles(writer, [*c15, *c5_short])
        loaded_4h, tf_4h = load_frvp_source_bars(
            writer, "ETH/USDT:USDT", "4h", min_open_ts=0, max_close_ts=int(close_ts[-1])
        )
        assert loaded_4h is not None and tf_4h == "15m" and len(loaded_4h) == len(m15_open)


def test_confirmed_breaks_supports_canonical_2_to_3_full_body_confirmation() -> None:
    from pt_platform.indicators.swing_breaks import confirmed_breaks

    seq: list[Bar] = [(100.0, 101.0, 99.0, 100.5)] * 34
    seq[3] = (96.0, 100.0, 90.0, 94.0)
    seq[7] = (102.0, 105.0, 100.0, 104.0)
    seq[11] = (97.0, 100.0, 92.0, 94.0)
    seq[15] = (102.0, 108.0, 100.0, 104.0)
    seq[19] = (99.0, 100.0, 96.0, 98.0)
    seq[23] = (101.0, 110.0, 100.0, 102.0)
    # Body 1 at 27 breaks strictly < 96, bar 28 pauses as doji (< 96), body 2 at 29 confirms 2-of-3.
    seq[27:31] = [
        (95.5, 96.0, 93.5, 94.0),
        (94.0, 94.8, 93.2, 94.0),  # doji pause (open == close)
        (94.0, 94.5, 91.5, 92.0),  # 2nd full body within 3 bars
        (92.0, 92.5, 90.0, 90.5),
    ]
    data = bars(seq)
    hits = list(confirmed_breaks(data))
    assert any(not brk.bull and t == 29 for t, brk in hits)


def test_accumulation_range_expanded_drift_and_double_trap_va_squeeze() -> None:
    from pt_platform.indicators.accumulation import Accumulation, compact_body_range
    from pt_platform.indicators.liquidity_detector import LiquidityZone, _find_squeeze_in_direction

    pot = Accumulation(0, 10, 95.0, 105.0, touches=3, expanded=False, first_touch_side=1)
    assert pot.stage == "POTENTIAL_RANGE" and pot.range_status == "POTENTIAL_RANGE"
    exp = Accumulation(0, 12, 94.0, 106.0, touches=3, expanded=True, first_touch_side=-1)
    assert exp.stage == "POTENTIAL_RANGE" and exp.range_status == "RANGE_EXPANDED"
    conf = Accumulation(0, 15, 95.0, 105.0, touches=4, expanded=False, first_touch_side=1)
    assert conf.stage == "CONFIRMED_RANGE" and conf.range_status == "CONFIRMED_RANGE"

    opens = [100.0 + i * 0.2 for i in range(12)]
    closes = [100.1 + i * 0.2 for i in range(12)]
    assert compact_body_range(opens, closes, 11, 0, atr=5.0, min_touches=3) is None

    upper = LiquidityZone(
        zone_id="u", kind="BASE", construct="PURE_BASE", direction="BULL", state="ACTIVE",
        start_idx=20, end_idx=25, confirmed_idx=26, start_ts=20, end_ts=25, confirmed_ts=26,
        top=110.0, bottom=105.0, poc=108.0, touches=4, val=107.0, vah=109.0,
    )
    deep = LiquidityZone(
        zone_id="d", kind="BASE", construct="PURE_BASE", direction="BULL", state="ACTIVE",
        start_idx=1, end_idx=5, confirmed_idx=6, start_ts=1, end_ts=5, confirmed_ts=6,
        top=104.0, bottom=95.0, poc=99.0, touches=4, val=98.0, vah=100.0,
    )
    assert _find_squeeze_in_direction(upper, [deep], 106.0, 102.0, "BULL", 30) is None
    assert _find_squeeze_in_direction(upper, [deep], 106.0, 99.5, "BULL", 30) == 0


@pytest.mark.parametrize("mirror", [False, True])
def test_mitigated_requires_va_contact_not_outer_box_rim(mirror: bool) -> None:
    # Regression for KOMA 15m LONG (mirror=False) & TLM 15m SHORT (mirror=True):
    # outer box rim touch outside [val, vah] must NOT mark the zone MITIGATED.
    seq: list[Bar] = []
    for _ in range(10):
        seq.append((100.0, 100.6, 99.6, 100.0))
        seq.append((100.0, 100.4, 99.4, 100.0))
    # Wide outlier wicks on two bars establish outer box [98.0, 102.0] while VA stays near 100
    seq[2] = (100.0, 102.0, 99.6, 100.0)
    seq[5] = (100.0, 100.5, 98.0, 100.0)
    # Breakout well above 102.0
    seq.append((100.2, 104.5, 100.0, 104.0))
    if mirror:
        seq = [(200.0 - o, 200.0 - lo, 200.0 - h, 200.0 - c) for o, h, lo, c in seq]
    base_data = bars(seq)
    base_res = compute_liquidity_detector(base_data)
    assert len(base_res.zones) == 1
    z = base_res.zones[0]
    assert z.val is not None and z.vah is not None
    if not mirror:
        assert z.vah < z.top
        rim_touch = (103.5, 104.5, 0.5 * (z.vah + z.top), 104.0)
        va_touch = (103.5, 104.5, 0.5 * (z.val + z.vah), 104.0)
    else:
        assert z.val > z.bottom
        rim_touch = (96.5, 0.5 * (z.bottom + z.val), 95.5, 96.0)
        va_touch = (96.5, 0.5 * (z.val + z.vah), 95.5, 96.0)
    after_rim = compute_liquidity_detector(bars([*seq, rim_touch]))
    assert after_rim.zones[0].state == "ACTIVE"
    assert after_rim.zones[0].first_touch_idx is None
    after_va = compute_liquidity_detector(bars([*seq, rim_touch, va_touch]))
    assert after_va.zones[0].state == "MITIGATED"


def test_ema200_sma_seed_dampens_500_bar_shift_jump() -> None:
    from pt_platform.indicators.profile_context import course_factors

    arr = np.full(501, 100.0, dtype=np.float64)
    arr[0] = 1000.0
    full = course_factors(arr)
    shifted = course_factors(arr[1:])
    # Prefix causality
    pref = course_factors(arr[:450])
    assert pref.ema200[-1] == full.ema200[449]
    # Shift invariance: SMA-seed dampens bar-0 outlier jump from ~6.12 down to < 0.5
    diff = abs(float(full.ema200[500]) - float(shifted.ema200[499]))
    assert diff < 0.5


def test_pt_canon_01_three_point_range_is_potential_not_active_poc() -> None:
    from pt_platform.indicators.accumulation import find_accumulation

    # Counterexample from audit: 3 alternating points (110 -> 100 -> 109) + pullback >= 50%.
    # With atr=6.0 height=10 <= 2.0*atr (4-bar ceiling), Stage A detects POTENTIAL_RANGE (touches=3)
    # while Stage B (min_touches=4) strictly rejects it.
    acc3 = find_accumulation(
        [110.0, 104.0, 109.0, 106.0],
        [107.0, 100.0, 106.0, 104.0],
        4,
        6.0,
        min_touches=3,
    )
    assert acc3 is not None and acc3.touches == 3
    assert acc3.stage == "POTENTIAL_RANGE"
    acc4 = find_accumulation(
        [110.0, 104.0, 109.0, 106.0],
        [107.0, 100.0, 106.0, 104.0],
        4,
        6.0,
        min_touches=4,
    )
    assert acc4 is None
    # SLX 1h SHORT counterexample: 3-point range + downward breakdown does NOT create ACTIVE_POC
    slx: list[Bar] = [
        (109.0, 110.0, 107.0, 108.0),
        (104.0, 104.5, 100.0, 101.0),
        (108.0, 109.0, 106.0, 107.0),
        (106.0, 106.5, 104.0, 104.5),
        (104.0, 104.5, 95.0, 96.0),
    ]
    res = compute_liquidity_detector(bars(slx), tf="1h")
    assert not any(z.kind in ("BASE", "RANGE") for z in res.zones)


def test_1h_compact_body_range_requires_four_touches() -> None:
    # 7-bar wick-heavy 1h body range with only 3 alternating closing visits + body breakout
    # must NOT confirm an ACTIVE_POC zone (PT-CANON-01 requires min_touches=4).
    seq: list[Bar] = [
        (100.0, 108.0, 92.0, 100.0),
        (100.0, 108.0, 92.0, 100.0),
        (100.0, 109.0, 91.0, 102.0),  # visit 1: high
        (102.0, 108.0, 92.0, 98.0),   # visit 2: low
        (98.0, 109.0, 91.0, 102.0),   # visit 3: high
        (102.0, 106.0, 94.0, 100.0),
        (100.0, 106.0, 94.0, 100.0),
        (100.0, 106.0, 94.0, 100.0),
        (100.0, 114.0, 99.0, 113.0),  # exit above all bodies
    ]
    res = compute_liquidity_detector(bars(seq), tf="1h")
    assert not any(z.kind in ("BASE", "RANGE") and z.touches < 4 for z in res.zones)


@pytest.mark.parametrize("mirror", [False, True])
@pytest.mark.parametrize("fault", ["equal", "wick", "inside", "no_leg", "reclaim"])
def test_pp_rejects_unproven_early_break(fault: str, mirror: bool) -> None:
    from pt_platform.indicators.swing_breaks import confirmed_breaks

    # Synthetic uptrend with protected low 92, internal support 96 and failed high 106.
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 34
    seq[3] = (96, 100, 90, 94)
    seq[7] = (102, 105, 100, 104)
    seq[11] = (97, 100, 92, 94)
    seq[15] = (102, 108, 100, 104)
    seq[19] = (99, 100, 96, 98)
    seq[23] = (101, 106, 100, 102)
    seq[27:29] = [(95, 96, 94, 94), (94, 95, 93, 93)]
    if fault == "equal":
        seq[23] = (101, 108, 100, 102)
    elif fault == "wick":
        seq[27] = (99, 100, 94, 99.5)
    elif fault == "inside":
        seq[27] = (97, 98, 94, 95)
    elif fault == "no_leg":
        seq[3] = seq[0]
    else:
        seq[28] = (94, 100, 93, 99)
    if mirror:
        seq = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in seq]
    data = bars(seq)
    assert not list(confirmed_breaks(data))
    assert not compute_liquidity_detector(data, tf="4h").pp_signal.any()
