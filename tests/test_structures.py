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
        (44596.5, 44695.4, 44418.2, 44520.0),
        (44519.9, 44577.8, 44270.0, 44304.6),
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


def test_multi_bar_full_cross_flips_to_trap_and_supports_double_trap() -> None:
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
    res = compute_liquidity_detector(data)
    z = res.zones[0]
    assert z.state == "TRAP"
    assert z.direction == "BEAR"
    assert z.original_direction == "BULL"
    assert z.trap_idx == 23
    assert res.trap_signal[23] == -1
    for end in range(1, len(data) + 1):
        pref = compute_liquidity_detector(data.slice_prefix(end))
        assert np.array_equal(pref.trap_signal, res.trap_signal[:end])

    # Multi-bar TRAP on upper base followed within 2 bars by squeeze into deep base -> DOUBLE_TRAP.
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
    sq_res = compute_liquidity_detector(sq_data)
    deep, near = [x for x in sq_res.zones if x.kind == "BASE"]
    assert deep.state == "MITIGATED"
    assert near.state == "DOUBLE_TRAP" and near.direction == "BULL"
    assert sq_res.double_trap_signal[-1] == 1
    for end in range(1, len(sq_data) + 1):
        sq_pref = compute_liquidity_detector(sq_data.slice_prefix(end))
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

    # 1-bar DOUBLE_TRAP directly from ACTIVE BASE_PLUS_BASE
    one_bar = bars([*prefix, (104.0, 105.5, 91.0, 104.5)])
    res_1 = compute_liquidity_detector(one_bar)
    dt_1 = next(
        z for z in res_1.zones if z.state == "DOUBLE_TRAP" and z.construct == "BASE_PLUS_BASE"
    )
    assert dt_1.direction == "BULL"
    assert (dt_1.structure_low, dt_1.structure_high) == (99.0, 103.0)

    # 2-bar TRAP -> DOUBLE_TRAP across two closed candles
    two_bar = bars(
        [
            *prefix,
            (103.8, 104.0, 98.5, 98.7),
            (98.7, 105.5, 91.0, 104.5),
        ]
    )
    mid_res = compute_liquidity_detector(two_bar.slice_prefix(len(prefix) + 1))
    mid_trap = next(z for z in mid_res.zones if z.construct == "BASE_PLUS_BASE")
    assert mid_trap.state == "TRAP" and mid_trap.structure_low is None

    res_2 = compute_liquidity_detector(two_bar)
    dt_2 = next(
        z for z in res_2.zones if z.state == "DOUBLE_TRAP" and z.construct == "BASE_PLUS_BASE"
    )
    assert dt_2.direction == "BULL"
    assert (dt_2.structure_low, dt_2.structure_high) == (dt_1.structure_low, dt_1.structure_high)

    for end in range(1, len(two_bar) + 1):
        pref = compute_liquidity_detector(two_bar.slice_prefix(end))
        assert np.array_equal(pref.trap_signal, res_2.trap_signal[:end])
        assert np.array_equal(pref.double_trap_signal, res_2.double_trap_signal[:end])
