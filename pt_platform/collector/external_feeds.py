"""External market macro feeds via aiohttp: CRYPTOCAP (dominance/supply) & CME schedule."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Mapping
from typing import Any, Protocol, runtime_checkable

import aiohttp

from pt_platform.core.json_codec import JSONDecodeError, dumps_str, loads
from pt_platform.core.types import CmeSessionMode, cme_market_schedule
from pt_platform.storage.db import DBWriter

LOGGER = logging.getLogger("pt_platform.collector.external_feeds")

_COINGECKO_GLOBAL_URL = "https://api.coingecko.com/api/v3/global"
_COINGECKO_STABLES_URL = (
    "https://api.coingecko.com/api/v3/coins/markets"
    "?vs_currency=usd&ids=tether,usd-coin,dai&per_page=10&page=1"
)


@runtime_checkable
class HttpSessionLike(Protocol):
    """Minimal aiohttp ClientSession subset for typed testing without mocks of aiohttp."""

    def get(self, url: str, **kwargs: Any) -> Any: ...


def resolve_mcap_ticker(symbol: str, symbol_map: Mapping[str, str]) -> str:
    """Resolve exchange futures/spot symbol to CRYPTOCAP M.Cap ticker (R-28)."""
    base = symbol.split("/", 1)[0].strip().upper()
    if base.endswith("USDT") and "/" not in symbol:
        base = base[:-4]
    return symbol_map.get(base, base)


def _finite_nonneg_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        parsed = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) and parsed >= 0.0 else None


def analyze_cryptocap_snapshot(
    *,
    total_market_cap_usd: float,
    btc_dominance_pct: float,
    stable_market_cap_usd: float,
    stable_supply_prev_usd: float | None = None,
    max_supply_drift_pct: float = 3.0,
) -> dict[str, Any]:
    """Compute dominance & stablecoin supply stability metrics (R-28 / R-29)."""
    tot = (
        total_market_cap_usd
        if math.isfinite(total_market_cap_usd) and total_market_cap_usd >= 0.0
        else 0.0
    )
    btc = (
        btc_dominance_pct
        if math.isfinite(btc_dominance_pct) and btc_dominance_pct >= 0.0
        else 0.0
    )
    stable_finite = math.isfinite(stable_market_cap_usd) and stable_market_cap_usd >= 0.0
    stable = stable_market_cap_usd if stable_finite else 0.0
    total_valid = tot > 0.0
    stable_dom = 100.0 * stable / tot if total_valid else 0.0
    supply_change_pct = 0.0
    supply_stable = stable_finite
    if (
        stable_supply_prev_usd is not None
        and math.isfinite(stable_supply_prev_usd)
        and stable_supply_prev_usd > 0.0
    ):
        if stable_finite:
            supply_change_pct = (
                100.0 * (stable - stable_supply_prev_usd) / stable_supply_prev_usd
            )
            supply_stable = abs(supply_change_pct) <= max_supply_drift_pct
        else:
            supply_stable = False
    return {
        "total_market_cap_usd": tot,
        "btc_dominance_pct": btc,
        "stable_market_cap_usd": stable,
        "stable_dominance_pct": round(stable_dom, 4),
        "supply_change_pct": round(supply_change_pct, 4),
        "supply_stable": supply_stable,
    }


async def _fetch_json(session: HttpSessionLike, url: str, timeout_s: float) -> Any:
    timeout = aiohttp.ClientTimeout(total=timeout_s)
    async with session.get(url, timeout=timeout, headers={"Accept": "application/json"}) as resp:
        raw = await resp.read()
        if resp.status >= 400:
            raise ValueError(f"HTTP {resp.status} for {url}")
        return loads(raw)


async def fetch_cryptocap_snapshot(
    session: HttpSessionLike,
    *,
    prev_stable_mcap_usd: float | None = None,
    timeout_s: float = 8.0,
) -> dict[str, Any] | None:
    """Fetch CRYPTOCAP dominance & stablecoin market cap metrics via aiohttp."""
    try:
        global_payload = await _fetch_json(session, _COINGECKO_GLOBAL_URL, timeout_s)
        stables_payload = await _fetch_json(session, _COINGECKO_STABLES_URL, timeout_s)
    except (aiohttp.ClientError, TimeoutError, JSONDecodeError, ValueError, OSError) as exc:
        LOGGER.warning("CRYPTOCAP feed fetch failed: %s", exc)
        return None
    if not isinstance(global_payload, dict) or not isinstance(stables_payload, list):
        LOGGER.warning("Unexpected CRYPTOCAP payload shape")
        return None
    data = global_payload.get("data")
    if not isinstance(data, dict):
        return None
    tot_map = data.get("total_market_cap")
    pct_map = data.get("market_cap_percentage")
    if not isinstance(tot_map, dict) or not isinstance(pct_map, dict):
        return None
    total_mcap = _finite_nonneg_float(tot_map.get("usd"))
    btc_dom = _finite_nonneg_float(pct_map.get("btc"))
    if total_mcap is None or total_mcap <= 0.0 or btc_dom is None:
        LOGGER.warning("Ignoring incomplete CRYPTOCAP quote payload")
        return None
    stable_mcap = 0.0
    valid_stables = 0
    for item in stables_payload:
        if isinstance(item, dict):
            cap_val = _finite_nonneg_float(item.get("market_cap"))
            if cap_val is not None and cap_val > 0.0:
                stable_mcap += cap_val
                valid_stables += 1
    if valid_stables == 0 or not math.isfinite(stable_mcap) or stable_mcap <= 0.0:
        LOGGER.warning("Ignoring incomplete CRYPTOCAP stablecoins payload")
        return None
    return analyze_cryptocap_snapshot(
        total_market_cap_usd=total_mcap,
        btc_dominance_pct=btc_dom,
        stable_market_cap_usd=stable_mcap,
        stable_supply_prev_usd=prev_stable_mcap_usd,
    )


async def refresh_external_feeds(
    *,
    writer: DBWriter,
    session: HttpSessionLike,
    binance_btc_mark: float | None,
    cme_session_mode: CmeSessionMode,
    weekend_cancel_before_open_hours: float,
    now_ms: int | None = None,
) -> int:
    """Poll CRYPTOCAP and persist local CME session schedule to market.db (no Yahoo scraping)."""
    del binance_btc_mark
    ts_ms = int(time.time() * 1000) if now_ms is None else now_ms
    prev_row = await asyncio.to_thread(
        writer.fetchone,
        "SELECT payload_json FROM external_feed_snapshots WHERE feed_key = 'CRYPTOCAP'",
    )
    prev_stable: float | None = None
    if prev_row is not None and prev_row[0]:
        try:
            prev_obj = loads(str(prev_row[0]))
            if isinstance(prev_obj, dict):
                val = prev_obj.get("stable_market_cap_usd")
                if (
                    not isinstance(val, bool)
                    and isinstance(val, (int, float))
                    and math.isfinite(float(val))
                    and float(val) >= 0.0
                ):
                    prev_stable = float(val)
        except (JSONDecodeError, ValueError, TypeError, OverflowError):
            LOGGER.warning("Ignoring corrupt previous CRYPTOCAP payload")

    cap = await fetch_cryptocap_snapshot(session, prev_stable_mcap_usd=prev_stable)
    sched = cme_market_schedule(
        ts_ms,
        session_mode=cme_session_mode,
        weekend_cancel_before_open_hours=weekend_cancel_before_open_hours,
    )
    rows: list[tuple[str, str, int, str]] = []
    if cap is not None:
        rows.append(("CRYPTOCAP", "coingecko", ts_ms, dumps_str(cap)))
    rows.append(("CME_BTC", "cme_schedule", ts_ms, dumps_str(sched)))
    def _persist() -> int:
        with writer.transaction(defer_checkpoint=True) as conn:
            conn.executemany(
                """INSERT OR REPLACE INTO external_feed_snapshots
                   (feed_key, source, fetched_at_ms, payload_json) VALUES (?, ?, ?, ?)""",
                rows,
            )
        return len(rows)

    return await asyncio.to_thread(_persist)
