"""Flat closed-candle signal & TradePlan evaluator for pt-collector."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Mapping, Sequence

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import Candle, Instrument, TickerSnapshot
from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_data import load_market_series
from pt_platform.storage.market_store import write_alert, write_trade_plan_and_alert
from pt_platform.strategies.common import StrategyCooldownTracker, StrategyPolicy
from pt_platform.strategies.peak_dump_strategy import evaluate_peak_dump_strategy
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy


def _alert_id(module: str, symbol: str, tf: str, bar_ts: int, tag: str) -> str:
    raw = f"{module}|{symbol}|{tf}|{bar_ts}|{tag}".encode()
    return hashlib.sha256(raw).hexdigest()[:24]


class SignalEngine:
    """Evaluates strategies & alerts strictly on closed candles and writes to market.db."""

    def __init__(
        self,
        *,
        writer: DBWriter,
        policy: StrategyPolicy | None = None,
    ) -> None:
        self._writer = writer
        self._policy = policy or StrategyPolicy()
        self._cooldown = StrategyCooldownTracker(self._policy.cooldown_ms)

    def process_closed_candles(
        self,
        candles: Sequence[Candle],
        instruments: Mapping[str, Instrument],
        *,
        latest_tickers: Mapping[str, TickerSnapshot] | None = None,
        max_ticker_age_ms: int = 600_000,
        excluded_series: set[tuple[str, str]] | None = None,
    ) -> tuple[int, int]:
        """Evaluate strategies and alerts for closed candles; returns `(plans, alerts)`."""
        now_ms = int(time.time() * 1000)
        plans_written = 0
        alerts_written = 0
        seen: set[tuple[str, str]] = set()

        for c in candles:
            if not c.is_closed or c.tf == "5m":
                continue
            key = (c.symbol, c.tf)
            if key in seen:
                continue
            if excluded_series is not None and key in excluded_series:
                continue
            seen.add(key)

            vol_24h = 0.0
            if latest_tickers is not None:
                snap = latest_tickers.get(c.symbol)
                if (
                    snap is not None
                    and snap.volume_24h_usdt > 0.0
                    and (now_ms - snap.ts_ms) <= max_ticker_age_ms
                ):
                    vol_24h = snap.volume_24h_usdt
            else:
                inst = instruments.get(c.symbol)
                if (
                    inst is not None
                    and inst.volume_24h_usdt > 0.0
                    and (now_ms - inst.updated_at_ms) <= max_ticker_age_ms
                ):
                    vol_24h = inst.volume_24h_usdt
            series = load_market_series(
                self._writer, c.symbol, c.tf, limit=260, min_bars=30, include_force_orders=False
            )
            if series is None:
                continue
            ohlcv = series.ohlcv

            # 1. Strategy 1: Profile Strategy (15m / 1h / 4h)
            if c.tf in ("15m", "1h", "4h"):
                plan = evaluate_profile_strategy(
                    symbol=c.symbol,
                    tf=c.tf,
                    ohlcv=ohlcv,
                    volume_24h_usdt=vol_24h,
                    now_ms=now_ms,
                    policy=self._policy,
                    cooldown=self._cooldown,
                )
                if plan is not None:
                    aid = _alert_id("profile_strategy", c.symbol, c.tf, c.open_ts, plan.direction)
                    ttl_min = max((plan.expires_at_ms - now_ms) // 60_000, 1)
                    body = (
                        f"Entry {plan.entry_price:.6g} | SL {plan.sl_price:.6g} | "
                        f"TP {plan.tp_price:.6g} | TTL {ttl_min}m ({plan.reason})"
                    )
                    p_ok, a_ok = write_trade_plan_and_alert(
                        self._writer,
                        plan,
                        alert_id=aid,
                        module="signals",
                        severity="P1",
                        title=f"Profile {plan.direction} | {c.symbol} ({c.tf})",
                        body=body,
                        payload_json=dumps_str(plan),
                        bar_ts=c.open_ts,
                        created_at_ms=now_ms,
                    )
                    if p_ok:
                        plans_written += 1
                    if a_ok:
                        alerts_written += 1

            # 2. Strategy 2: Peak & Dump (15m / 30m)
            if c.tf in ("15m", "30m"):
                pd_plan = evaluate_peak_dump_strategy(
                    symbol=c.symbol,
                    tf=c.tf,
                    ohlcv=ohlcv,
                    volume_24h_usdt=vol_24h,
                    now_ms=now_ms,
                    policy=self._policy,
                    cooldown=self._cooldown,
                )
                if pd_plan is not None:
                    aid = _alert_id("peak_dump", c.symbol, c.tf, c.open_ts, pd_plan.direction)
                    ttl_min = max((pd_plan.expires_at_ms - now_ms) // 60_000, 1)
                    body = (
                        f"Entry {pd_plan.entry_price:.6g} | SL {pd_plan.sl_price:.6g} | "
                        f"TP {pd_plan.tp_price:.6g} | TTL {ttl_min}m ({pd_plan.reason})"
                    )
                    p_ok, a_ok = write_trade_plan_and_alert(
                        self._writer,
                        pd_plan,
                        alert_id=aid,
                        module="signals",
                        severity="P1",
                        title=f"Peak&Dump {pd_plan.direction} | {c.symbol} ({c.tf})",
                        body=body,
                        payload_json=dumps_str(pd_plan),
                        bar_ts=c.open_ts,
                        created_at_ms=now_ms,
                    )
                    if p_ok:
                        plans_written += 1
                    if a_ok:
                        alerts_written += 1

            # 3. Divergences alert on confirmed last bar (15m / 1h / 4h / 1d)
            if c.tf in ("15m", "1h", "4h", "1d"):
                div = compute_divergences(ohlcv)
                last_idx = len(ohlcv) - 1
                for sig in div.signals:
                    if sig.confirmed_idx != last_idx:
                        continue
                    aid = _alert_id(
                        "divergences", c.symbol, c.tf, c.open_ts, f"{sig.kind}_{sig.metric}"
                    )
                    if write_alert(
                        self._writer,
                        alert_id=aid,
                        symbol=c.symbol,
                        tf=c.tf,
                        module="divergences",
                        severity="P2",
                        title=f"{sig.kind} ({sig.metric}) | {c.symbol} ({c.tf})",
                        body=f"Price {sig.price1:.6g}->{sig.price2:.6g} | Str {sig.strength}",
                        payload_json=dumps_str(sig),
                        bar_ts=c.open_ts,
                        created_at_ms=now_ms,
                    ):
                        alerts_written += 1

            # 4. Spot bottom monitor (1D only -> alert only, no futures TradePlan)
            if c.tf == "1d":
                rev = compute_reversal_zones(ohlcv)
                if bool(rev.accumulation_bar[-1]) and write_alert(
                    self._writer,
                    alert_id=_alert_id("reversal_zones", c.symbol, "1d", c.open_ts, "ACCUM"),
                    symbol=c.symbol,
                    tf="1d",
                    module="spot_bottom",
                    severity="P1",
                    title=f"Spot Bottom Accumulation | {c.symbol} (1D)",
                    body=(
                        f"Close {ohlcv.close[-1]:.6g} | Floor {rev.macro_floor[-1]:.6g} | "
                        f"Cap {rev.capitulation_index[-1]:.1f}"
                    ),
                    payload_json=dumps_str(
                        {
                            "close": float(ohlcv.close[-1]),
                            "macro_floor": float(rev.macro_floor[-1]),
                            "capitulation": float(rev.capitulation_index[-1]),
                        }
                    ),
                    bar_ts=c.open_ts,
                    created_at_ms=now_ms,
                ):
                    alerts_written += 1

        return plans_written, alerts_written
