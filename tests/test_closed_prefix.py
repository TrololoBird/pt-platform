"""Optimized collector projections must equal the full closed-window calculations."""

from dataclasses import fields, replace

import numpy as np

from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.liquidity_detector import (
    compute_liquidity_detector,
    prepare_liquidity_prefix,
)
from tests.test_indicators_stage2_3 import _make_synthetic_ohlcv


def test_prepared_prefix_matches_full_recalculation() -> None:
    bars = _make_synthetic_ohlcv(500)
    for n in [4, 7, 20, 100, *range(450, 501)]:
        closed = bars.slice_prefix(n)
        previous = prepare_liquidity_prefix(closed.slice_prefix(n - 1), symbol="BTC", tf="15m")
        for data in (closed, replace(closed, high=closed.high + 0.1)):
            full = compute_liquidity_detector(data, symbol="BTC", tf="15m")
            resumed = compute_liquidity_detector(data, symbol="BTC", tf="15m", prefix=previous)
            for f in fields(full):
                np.testing.assert_equal(getattr(full, f.name), getattr(resumed, f.name))


def test_recent_divergences_keep_full_lookback_and_oscillators() -> None:
    for seed in range(10):
        bars = _make_synthetic_ohlcv(500, seed=seed)
        full = compute_divergences(bars)
        tail = compute_divergences(bars, confirmations_from=465)
        assert tail.signals == tuple(s for s in full.signals if s.confirmed_idx >= 465)
        for f in fields(full):
            if f.name != "signals":
                np.testing.assert_equal(getattr(full, f.name)[465:], getattr(tail, f.name)[465:])
