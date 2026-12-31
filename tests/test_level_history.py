"""Synthetic native bars for the seven mirrored cases on course p. 28."""

import pytest

from pt_platform.core.types import TF_MS
from pt_platform.indicators.liquidity_detector import LiquidityZone, compute_liquidity_detector
from tests.test_structures import BASE, BREAK, Bar, bars

STEP = TF_MS["1h"]
PASS: Bar = (103, 104, 96, 97)
RETURN: Bar = (97, 104, 96, 103)
RETEST: Bar = (97, 99.5, 96, 97)
AWAY: Bar = (97, 98, 96, 97)


def detect(seq: list[Bar], mirror: bool) -> tuple[LiquidityZone, ...]:
    values = [*BASE, BREAK, *seq]
    if mirror:
        values = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in values]
    data = bars(values)
    data.open_ts[:] *= STEP
    return compute_liquidity_detector(data, tf="1h", symbol="SYNTH").zones


def profile(low: float, high: float, up: bool) -> list[Bar]:
    m = (high + low) / 2
    exit_bar = (m, high + 4, m, high + 3) if up else (m, m, low - 4, low - 3)
    return [(m, high, m, m), (m, m, low, m)] * 5 + [exit_bar]


@pytest.mark.parametrize("mirror", [False, True])
def test_p28_1_area_reaction_is_not_a_poc_fill(mirror: bool) -> None:
    rim = detect([(103, 104, 100.95, 103)], mirror)[0].history
    assert rim and rim.box_ms == 21 * STEP and rim.va_ms is None and rim.fresh
    zone = detect([(103, 104, 100.45, 103)], mirror)[0]
    facts = zone.history
    assert facts and facts.va_ms == facts.reaction_ms == 21 * STEP and facts.poc_ms is None
    assert not facts.fresh and facts.pass_ms is None and zone.state == "MITIGATED"
    assert zone.life_facts and zone.life_facts["order_status"] == "UNKNOWN"


@pytest.mark.parametrize("mirror", [False, True])
@pytest.mark.parametrize(
    ("case", "side"), [(2, "ORIGINAL_SIDE"), (5, "OTHER_SIDE"), (6, "ACROSS"), (7, "ACROSS")],
)
def test_p28_independent_profile_and_exit(case: int, side: str, mirror: bool) -> None:
    if case == 2:
        seq = [(103, 103, 100.95, 101.5), (110, 111, 109, 110), *profile(102, 104, True)]
    elif case == 5:
        seq = [PASS, *profile(96, 98, False)]
    elif case == 6:
        seq = profile(98, 102, False)
    else:
        seq = [(100, 102, 100, 101.5), (101.5, 101.5, 98, 98.5)] * 5
        seq.append((100, 106, 100, 105))
    before = detect(seq[:-1], mirror)[0]
    assert before.history and before.history.child_id is None
    parent, child = detect(seq, mirror)[:2]
    facts = parent.history
    assert facts and facts.child_side == side and facts.child_id == child.zone_id != parent.zone_id
    assert facts.child_exit_ms == child.confirmed_ts and child.start_ts > parent.confirmed_ts
    assert (parent.poc, parent.top, parent.bottom) == (before.poc, before.top, before.bottom)
    assert (child.direction == facts.role) == (case in (2, 7))
    if case in (6, 7):
        assert facts.rotation_ms == child.confirmed_ts and not facts.fresh
        assert facts.both_sides_ms == (child.confirmed_ts if case == 7 else None)
        assert facts.pair != "TWO_PASSES" and child.state == "ACTIVE"
    if case == 5:
        assert facts.pass_ms == 21 * STEP and facts.hold_ms == 22 * STEP


@pytest.mark.parametrize("mirror", [False, True])
@pytest.mark.parametrize("hold", [False, True])
def test_p28_3_4_retest_cannot_establish_old_position_outcome(mirror: bool, hold: bool) -> None:
    from pt_platform.strategies.profile_strategy import structural_stop

    prior = detect([], mirror)[0]
    # The same structural retest can follow a deep pass or a shallow hold.
    seq = [
        (103, 104, 98.8, 98.95), (98.95, 98.97, 98.8, 98.93), (98.93, 100.92, 98.8, 98.8),
    ] if hold else [PASS, RETEST]
    stop = structural_stop(prior)
    outer = 200 - min(b[2] for b in seq) if mirror else min(b[2] for b in seq)
    assert (outer < stop if mirror else outer > stop) == hold
    zone = detect(seq, mirror)[0]
    facts = zone.history
    assert facts and facts.pass_ms == 21 * STEP
    assert facts.retest_ms == (21 + len(seq) - 1) * STEP
    assert facts.hold_ms == (22 * STEP if hold else None)
    assert facts.resolved_role == ("BULL" if mirror else "BEAR")
    assert zone.life_facts and zone.life_facts["position_outcome"] == "UNKNOWN"
    assert not facts.fresh and facts.return_ms is None


@pytest.mark.parametrize("mirror", [False, True])
def test_opposite_passes_need_no_deeper_level_or_time_limit(mirror: bool) -> None:
    seq = [PASS, *[AWAY] * 5, RETURN]
    result = detect(seq, mirror)[0]
    facts = result.history
    assert facts and facts.pair == "TWO_PASSES" and facts.resolved_role == facts.role
    assert not facts.fresh and (facts.pass_ms, facts.return_ms) == (21 * STEP, 27 * STEP)
    for end in range(len(seq)):
        prefix = detect(seq[:end], mirror)[0]
        assert prefix.history and prefix.history.return_ms is None
        assert prefix.history.pass_ms == (facts.pass_ms if end else None)
        assert prefix.zone_id == result.zone_id
    wick = detect([(103, 104, 96, 103)], mirror)[0].history
    assert wick and wick.pair == "UNKNOWN" and wick.ambiguous_ms == 21 * STEP
    assert wick.pass_ms is None and wick.return_ms is None
    uncertain = detect([PASS, (97, 101, 96, 100), RETURN], mirror)[0].history
    assert uncertain and uncertain.pair == "UNKNOWN" and uncertain.resolved_role is None


def test_missing_bars_do_not_certify_a_round_trip() -> None:
    data = bars([*BASE, BREAK, PASS, RETURN])
    data.open_ts[:] *= STEP
    data.open_ts[-1] += STEP
    zone = compute_liquidity_detector(data, tf="1h").zones[0]
    assert zone.history and zone.history.pair == "UNKNOWN"
    assert zone.history.ambiguous_ms == 23 * STEP
    assert zone.life_facts and zone.life_facts["observed_double_trap"] == "UNKNOWN"


def test_l2_squeeze_does_not_prove_two_passes_in_one_bar() -> None:
    upper = [(o + 4, h + 4, low + 4, c + 4) for o, h, low, c in BASE]
    seq = [*BASE, BREAK, *upper, (104, 108, 104, 107), (107, 108, 100, 107)]
    detector = compute_liquidity_detector(bars(seq), tf="1h")
    near = detector.zones[1]
    assert not detector.double_trap_signal.any() and not near.entry_fresh
    assert near.state == "MITIGATED" and near.double_trap_idx is None
    assert near.first_touch_idx == 42 and near.history and near.history.squeeze_ms == 42
    assert near.history.reaction_ms is None and near.history.poc_ms == 42
    assert detector.zones[0].history and not detector.zones[0].history.fresh
    assert near.history and near.history.pass_ms is None and near.history.pair == "UNKNOWN"
    assert near.history.ambiguous_ms == 42


@pytest.mark.parametrize("mirror", [False, True])
def test_multi_bar_path_is_not_proof_of_absence_of_trade(mirror: bool) -> None:
    seq = [(103, 104, 99.6, 99.8), (99.8, 100, 98, 98.5), (98.5, 99, 97, 98), RETURN]
    before = detect(seq[:1], mirror)[0]
    assert before.history and before.history.pass_ms is None
    zone = detect(seq, mirror)[0]
    assert zone.history and zone.history.inner_close_ms == 21 * STEP
    assert (zone.history.pass_ms, zone.history.return_ms) == (22 * STEP, 24 * STEP)
    assert zone.history.pair == "UNKNOWN" and zone.history.resolved_role is None


def test_history_prefix_reuse_is_immutable_and_correction_safe() -> None:
    from pt_platform.indicators.liquidity_detector import prepare_liquidity_prefix

    seq = [*BASE, BREAK, PASS, AWAY, AWAY, RETURN]
    data = bars(seq)
    data.open_ts[:] *= STEP
    prior = prepare_liquidity_prefix(data.slice_prefix(len(seq) - 1), tf="1h", symbol="SYNTH")
    original = prior.result.zones[0].history
    assert original and original.return_ms is None
    actual = compute_liquidity_detector(data, tf="1h", symbol="SYNTH", prefix=prior)
    assert actual.zones == detect(seq[21:], False)
    data.open[21] = 97  # An opening gap cannot certify the same continuous traversal.
    corrected = compute_liquidity_detector(data, tf="1h", symbol="SYNTH", prefix=prior)
    assert corrected.zones == compute_liquidity_detector(data, tf="1h", symbol="SYNTH").zones
    assert corrected.zones[0].history and corrected.zones[0].history.pair == "UNKNOWN"
    assert prior.result.zones[0].history == original
