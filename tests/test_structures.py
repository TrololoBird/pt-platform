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
    result = compute_liquidity_detector(data)
    assert not result.pp_signal[:29].any()
    assert result.pp_signal[29] == (1 if mirror else -1)
    zone = next(z for z in result.zones if z.kind == "PP")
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


def test_two_crossings_without_deeper_level_are_independent_traps() -> None:
    data = bars([*BASE, BREAK, (103, 104, 96, 97), (97, 104, 96, 103), (103, 104, 100, 102)])
    result = compute_liquidity_detector(data)
    assert result.trap_signal[21] == -1
    assert result.double_trap_signal[22] == 0
    assert result.trap_signal[22] == 1
    assert result.first_touch_events[-1].zone.state == "TRAP"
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
        (101.0, 102.5, "BASE_PLUS_BASE", "MITIGATED"),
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
    result = compute_liquidity_detector(data)
    deep, near = [z for z in result.zones if z.kind == "BASE"]
    assert deep.state == "MITIGATED"
    assert isinstance(deep.swept_ts, int) and deep.swept_ts == data.open_ts[-1]
    assert near.state == "DOUBLE_TRAP" and near.direction == "BULL"
    assert near.first_touch_idx is None and result.double_trap_signal[-1] == 1


def test_squeeze_consumes_deep_zone_before_independent_reaction() -> None:
    narrow = [(101.2, 101.3, 101.19, 101.2), (101.2, 101.21, 101.1, 101.2)] * 10
    data = bars([*BASE, BREAK, *narrow, (101.2, 110, 101.2, 107), (107, 108, 100, 101.31)])
    result = compute_liquidity_detector(data)
    deep, near = [z for z in result.zones if z.kind == "BASE"]
    assert near.state == "DOUBLE_TRAP" and deep.state == "MITIGATED"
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
    result = compute_liquidity_detector(data)
    deep, near = [z for z in result.zones if z.kind == "BASE"]
    assert deep.state == "MITIGATED"
    assert near.state == "DOUBLE_TRAP" and near.direction == "BULL"
    assert near.first_touch_idx is None and result.double_trap_signal[-1] == 1
