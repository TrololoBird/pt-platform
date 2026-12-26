"""Unit tests for CRYPTOCAP and CME external feeds via aiohttp + schema storage."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from pt_platform.collector.external_feeds import (
    analyze_cryptocap_snapshot,
    cme_market_schedule,
    fetch_cryptocap_snapshot,
    refresh_external_feeds,
    resolve_mcap_ticker,
)
from pt_platform.core.json_codec import dumps_bytes, loads
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL


def _ts_ct(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    dt = datetime(year, month, day, hour, minute, tzinfo=ZoneInfo("America/Chicago"))
    return int(dt.astimezone(UTC).timestamp() * 1000)


def test_cme_schedule_5day_vs_7day_modes() -> None:
    # 7-day mode (post May 29, 2026): Saturday 12:00 CT is OPEN; only Mon-Fri 16:00-16:02
    # and Sat 02:00-04:00 CT are maintenance breaks.
    sat_noon = _ts_ct(2026, 6, 6, 12, 0)
    s7_open = cme_market_schedule(sat_noon, session_mode="7-day")
    assert s7_open["is_closed"] is False
    assert s7_open["cancel_weekend_orders"] is False

    sat_maint = _ts_ct(2026, 6, 6, 2, 30)
    s7_maint = cme_market_schedule(sat_maint, session_mode="7-day")
    assert s7_maint["is_closed"] is True
    assert s7_maint["break_kind"] == "WEEKEND_MAINT"

    fri_daily = _ts_ct(2026, 6, 5, 16, 1)
    assert cme_market_schedule(fri_daily, session_mode="7-day")["is_closed"] is True

    # 5-day legacy mode: Sat 12:00 CT is closed, far from open -> no urgent cancel yet;
    # Sun 14:30 CT (2.5h before 17:00 CT open) triggers cancel_weekend_orders with cutoff 3h.
    s5_sat = cme_market_schedule(
        sat_noon, session_mode="5-day", weekend_cancel_before_open_hours=3.0
    )
    assert s5_sat["is_closed"] is True
    assert s5_sat["cancel_weekend_orders"] is False

    sun_before_open = _ts_ct(2026, 6, 7, 14, 30)
    s5_urgent = cme_market_schedule(
        sun_before_open, session_mode="5-day", weekend_cancel_before_open_hours=3.0
    )
    assert s5_urgent["is_closed"] is True
    assert s5_urgent["cancel_weekend_orders"] is True


def test_cryptocap_dominance_supply_stability_and_mcap_ticker_map() -> None:
    snap = analyze_cryptocap_snapshot(
        total_market_cap_usd=2_000_000_000_000.0,
        btc_dominance_pct=55.0,
        stable_market_cap_usd=160_000_000_000.0,
        stable_supply_prev_usd=159_000_000_000.0,
    )
    assert snap["stable_dominance_pct"] == pytest.approx(8.0)
    assert snap["supply_stable"] is True

    minted = analyze_cryptocap_snapshot(
        total_market_cap_usd=2_020_000_000_000.0,
        btc_dominance_pct=54.5,
        stable_market_cap_usd=175_000_000_000.0,
        stable_supply_prev_usd=160_000_000_000.0,  # +9.375% supply mint -> unstable!
    )
    assert minted["supply_stable"] is False
    assert resolve_mcap_ticker("HYPE/USDT:USDT", {"HYPE": "HYPEH", "LIT": "LITL"}) == "HYPEH"
    assert resolve_mcap_ticker("BTC/USDT:USDT", {"HYPE": "HYPEH"}) == "BTC"


def test_refresh_external_feeds_persists_to_market_db(tmp_path: Path) -> None:
    class _FakeResp:
        def __init__(self, payload: Any, status: int = 200) -> None:
            self._body = dumps_bytes(payload)
            self.status = status

        async def __aenter__(self) -> _FakeResp:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def read(self) -> bytes:
            return self._body

    class _FakeSession:
        def __init__(self) -> None:
            self.urls: list[str] = []

        def get(self, url: str, **_kwargs: object) -> _FakeResp:
            self.urls.append(url)
            if "global" in url:
                return _FakeResp(
                    {
                        "data": {
                            "total_market_cap": {"usd": 2.5e12},
                            "market_cap_percentage": {"btc": 56.2, "eth": 12.1},
                        }
                    }
                )
            return _FakeResp(
                [
                    {"id": "tether", "market_cap": 1.2e11, "circulating_supply": 1.2e11},
                    {"id": "usd-coin", "market_cap": 4.0e10, "circulating_supply": 4.0e10},
                    {"id": "dai", "market_cap": 5.0e9, "circulating_supply": 5.0e9},
                ]
            )

    sess = _FakeSession()
    with DBWriter(tmp_path / "m.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        written = asyncio.run(
            refresh_external_feeds(
                writer=writer,
                session=sess,
                binance_btc_mark=96_000.0,
                cme_session_mode="7-day",
                weekend_cancel_before_open_hours=3.0,
                now_ms=_ts_ct(2026, 6, 6, 12, 0),
            )
        )
        assert written >= 2
        assert all("finance" not in u for u in sess.urls)
        row_cap = writer.fetchone(
            "SELECT payload_json FROM external_feed_snapshots WHERE feed_key='CRYPTOCAP'"
        )
        row_cme = writer.fetchone(
            "SELECT source, payload_json FROM external_feed_snapshots WHERE feed_key='CME_BTC'"
        )
        assert row_cap is not None and row_cme is not None
        cap = loads(row_cap[0])
        cme = loads(row_cme[1])
        assert row_cme[0] == "cme_schedule"
        assert cap["btc_dominance_pct"] == pytest.approx(56.2)
        assert cap["stable_dominance_pct"] == pytest.approx(6.6)
        assert cme["session_mode"] == "7-day"
        assert cme["is_closed"] is False


def test_external_feeds_rejects_malformed_json_and_preserves_last_good_snapshot(
    tmp_path: Path,
) -> None:
    class _RawResp:
        def __init__(self, body: bytes, status: int = 200) -> None:
            self._body = body
            self.status = status

        async def __aenter__(self) -> _RawResp:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def read(self) -> bytes:
            return self._body

    class _RawSession:
        def __init__(self, bodies: dict[str, bytes]) -> None:
            self._bodies = bodies

        def get(self, url: str, **_kwargs: object) -> _RawResp:
            for k, v in self._bodies.items():
                if k in url:
                    return _RawResp(v)
            return _RawResp(b"{}")

    bad_cap_cases: list[bytes] = [
        b'{"data":{"total_market_cap":{"usd":[1]},"market_cap_percentage":{"btc":50}}}',
        b'{"data":{"total_market_cap":{"usd":"bad"},"market_cap_percentage":{"btc":50}}}',
        b'{"data":{"total_market_cap":{"usd":1e12},"market_cap_percentage":{"btc":true}}}',
        b'{"data":{"total_market_cap":{"usd":{}},"market_cap_percentage":{"btc":50}}}',
        b'{"data":{"total_market_cap":{"usd":0},"market_cap_percentage":{"btc":50}}}',
    ]
    for payload in bad_cap_cases:
        res = asyncio.run(
            fetch_cryptocap_snapshot(_RawSession({"global": payload, "coins/markets": b"[]"}))
        )
        assert res is None

    # Valid global + empty or all-malformed stablecoins must also return None
    valid_global = (
        b'{"data":{"total_market_cap":{"usd":2.5e12},"market_cap_percentage":{"btc":55}}}'
    )
    for bad_stables in (b"[]", b'[{"id":"tether","market_cap":"bad"}]'):
        res = asyncio.run(
            fetch_cryptocap_snapshot(
                _RawSession({"global": valid_global, "coins/markets": bad_stables})
            )
        )
        assert res is None

    nan_cap = analyze_cryptocap_snapshot(
        total_market_cap_usd=100.0,
        btc_dominance_pct=50.0,
        stable_market_cap_usd=float("nan"),
        stable_supply_prev_usd=90.0,
    )
    assert nan_cap["stable_market_cap_usd"] == 0.0
    assert nan_cap["supply_stable"] is False

    # Persisted valid CRYPTOCAP row must NOT be overwritten on malformed payload
    with DBWriter(tmp_path / "keep_good.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        cap_prev = '{"total_market_cap_usd":2e12,"stable_market_cap_usd":1.5e11}'
        with writer.transaction() as conn:
            conn.execute(
                "INSERT INTO external_feed_snapshots VALUES ('CRYPTOCAP', 'coingecko', 1000, ?)",
                (cap_prev,),
            )
        asyncio.run(
            refresh_external_feeds(
                writer=writer,
                session=_RawSession({"global": bad_cap_cases[3], "coins/markets": b"[]"}),
                binance_btc_mark=float("nan"),
                cme_session_mode="7-day",
                weekend_cancel_before_open_hours=3.0,
                now_ms=_ts_ct(2026, 6, 6, 12, 0),
            )
        )
        asyncio.run(
            refresh_external_feeds(
                writer=writer,
                session=_RawSession({"global": valid_global, "coins/markets": b"[]"}),
                binance_btc_mark=95_000.0,
                cme_session_mode="7-day",
                weekend_cancel_before_open_hours=3.0,
                now_ms=_ts_ct(2026, 6, 6, 12, 5),
            )
        )
        kept = writer.fetchone(
            "SELECT fetched_at_ms, payload_json FROM external_feed_snapshots "
            "WHERE feed_key='CRYPTOCAP'"
        )
        assert kept is not None and kept[0] == 1000 and kept[1] == cap_prev
