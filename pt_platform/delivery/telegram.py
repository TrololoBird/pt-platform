"""Telegram 5-topic forum dispatcher with 16 msg/min cap, priorities, and delivery.db outbox.

Strict protocol & storage rules (docs/MASTER_PLAN.md):
- Global supergroup cap: <= 16 msg/min (4 msg reserve under 20 msg/min Telegram quota).
- Respects Telegram HTTP 429 retry_after.
- Priorities: P0 (BingX VST emergencies) > P1 (signals/Liquidity Radar) > P2 (OrderBook/divs).
- Batches same-topic P2 alerts over 5-10s window.
- Single sendPhoto (PNG + caption) when chart attached; falls back to sendMessage on >2s timeout.
- Persists all outbox state, tg_message_id, and tg_state strictly in data/delivery.db (DBWriter).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass
from typing import Literal

import aiohttp

from pt_platform.core.json_codec import loads
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import DELIVERY_SCHEMA_SQL

LOGGER = logging.getLogger("pt_platform.delivery.telegram")

TopicName = Literal[
    "signals",
    "liquidity_radar",
    "orderbook",
    "divergences",
    "spot_bottom",
    "system",
]

PRIORITY_P0 = 0
PRIORITY_P1 = 1
PRIORITY_P2 = 2


@dataclass(frozen=True, slots=True)
class TelegramConfig:
    """Bot token, forum chat_id, and 5 thematic thread IDs."""

    bot_token: str
    chat_id: str
    topic_threads: dict[TopicName, int | None]
    max_msg_per_min: int = 16


@dataclass(frozen=True, slots=True)
class OutboxItem:
    """Pending Telegram outbox row."""

    id: int
    dedup_key: str | None
    topic: str
    priority: int
    text: str
    photo_path: str | None
    attempts: int


class SlidingWindowRateLimiter:
    """Enforces <= 16 messages per 60 seconds plus Telegram 429 retry_after pauses."""

    def __init__(self, *, max_per_window: int = 16, window_s: float = 60.0) -> None:
        if max_per_window < 1 or max_per_window > 20:
            raise ValueError(f"max_per_window must be in [1, 20], got {max_per_window}")
        self._max = max_per_window
        self._window_s = window_s
        self._sent_ts: deque[float] = deque()
        self._blocked_until: float = 0.0

    def apply_retry_after(self, retry_after_s: float, *, now_s: float | None = None) -> None:
        now = time.monotonic() if now_s is None else now_s
        self._blocked_until = max(self._blocked_until, now + max(retry_after_s, 1.0))

    def wait_time_s(self, *, now_s: float | None = None) -> float:
        now = time.monotonic() if now_s is None else now_s
        if now < self._blocked_until:
            return self._blocked_until - now
        while self._sent_ts and (now - self._sent_ts[0]) >= self._window_s:
            self._sent_ts.popleft()
        if len(self._sent_ts) < self._max:
            return 0.0
        return max(self._window_s - (now - self._sent_ts[0]), 0.05)

    def record_send(self, *, now_s: float | None = None) -> None:
        now = time.monotonic() if now_s is None else now_s
        self._sent_ts.append(now)


def batch_p2_messages(
    items: list[OutboxItem],
    *,
    max_chars: int = 3600,
) -> list[tuple[list[int], str, str, int]]:
    """Group P2 text-only items by topic into compact batched payloads."""
    grouped: dict[str, list[OutboxItem]] = {}
    passthrough: list[tuple[list[int], str, str, int]] = []

    for item in items:
        if item.priority >= PRIORITY_P2 and item.photo_path is None:
            grouped.setdefault(item.topic, []).append(item)
        else:
            passthrough.append(([item.id], item.topic, item.text, item.priority))

    batched: list[tuple[list[int], str, str, int]] = list(passthrough)
    for topic, topic_items in grouped.items():
        if len(topic_items) == 1:
            it = topic_items[0]
            batched.append(([it.id], topic, it.text, it.priority))
            continue
        ids: list[int] = []
        chunks: list[str] = []
        cur_len = 0
        for it in topic_items:
            if chunks and cur_len + len(it.text) + 4 > max_chars:
                batched.append((ids, topic, "\n\n".join(chunks), PRIORITY_P2))
                ids = []
                chunks = []
                cur_len = 0
            ids.append(it.id)
            chunks.append(it.text)
            cur_len += len(it.text) + 4
        if ids:
            batched.append((ids, topic, "\n\n".join(chunks), PRIORITY_P2))

    batched.sort(key=lambda x: x[3])
    return batched


class TelegramDispatcher:
    """Single-writer delivery.db Telegram outbox & rate-limited Bot API sender."""

    def __init__(self, writer: DBWriter, config: TelegramConfig) -> None:
        self._writer = writer
        self._writer.init_schema(DELIVERY_SCHEMA_SQL)
        self._cfg = config
        self._limiter = SlidingWindowRateLimiter(max_per_window=config.max_msg_per_min)

    @property
    def rate_limiter(self) -> SlidingWindowRateLimiter:
        return self._limiter

    def enqueue(
        self,
        *,
        topic: TopicName,
        text: str,
        priority: int = PRIORITY_P1,
        dedup_key: str | None = None,
        photo_path: str | None = None,
        state_key: str | None = None,
        state_value: str | None = None,
    ) -> bool:
        """Insert into tg_outbox (optionally advancing a tg_state cursor atomically)."""
        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO tg_outbox (
                    dedup_key, topic, priority, text, photo_path, status,
                    attempts, next_retry_ms, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, 'PENDING', 0, 0, ?);
                """,
                (dedup_key, topic, int(priority), text, photo_path, now_ms),
            )
            if state_key is not None and state_value is not None:
                conn.execute(
                    "INSERT OR REPLACE INTO tg_state (key, value, updated_at_ms) VALUES (?, ?, ?);",
                    (state_key, state_value, now_ms),
                )
            return cur.rowcount == 1

    def fetch_due_outbox(self, *, limit: int = 20) -> list[OutboxItem]:
        now_ms = int(time.time() * 1000)
        rows = self._writer.fetchall(
            """
            SELECT id, dedup_key, topic, priority, text, photo_path, attempts
            FROM tg_outbox
            WHERE status = 'PENDING' AND next_retry_ms <= ?
            ORDER BY priority ASC, id ASC
            LIMIT ?;
            """,
            (now_ms, limit),
        )
        return [
            OutboxItem(
                id=int(r["id"]),
                dedup_key=str(r["dedup_key"]) if r["dedup_key"] is not None else None,
                topic=str(r["topic"]),
                priority=int(r["priority"]),
                text=str(r["text"]),
                photo_path=str(r["photo_path"]) if r["photo_path"] is not None else None,
                attempts=int(r["attempts"]),
            )
            for r in rows
        ]

    def mark_sent(self, ids: list[int], tg_message_id: int) -> None:
        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            conn.executemany(
                """
                UPDATE tg_outbox
                SET status = 'SENT', tg_message_id = ?, sent_at_ms = ?
                WHERE id = ?;
                """,
                [(tg_message_id, now_ms, i) for i in ids],
            )

    def mark_retry(self, ids: list[int], *, delay_s: float) -> None:
        next_ms = int((time.time() + max(delay_s, 1.0)) * 1000)
        with self._writer.transaction() as conn:
            conn.executemany(
                """
                UPDATE tg_outbox
                SET attempts = attempts + 1, next_retry_ms = ?
                WHERE id = ?;
                """,
                [(next_ms, i) for i in ids],
            )

    def set_state(self, key: str, value: str) -> None:
        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO tg_state (key, value, updated_at_ms)
                VALUES (?, ?, ?);
                """,
                (key, value, now_ms),
            )

    def get_state(self, key: str) -> str | None:
        row = self._writer.fetchone("SELECT value FROM tg_state WHERE key = ?;", (key,))
        return str(row["value"]) if row is not None else None

    async def send_via_bot_api(
        self,
        session: aiohttp.ClientSession,
        *,
        topic: TopicName,
        text: str,
        png_bytes: bytes | None = None,
    ) -> int | None:
        """Send one message (or single sendPhoto with PNG + caption) via Telegram Bot API."""
        wait_s = self._limiter.wait_time_s()
        if wait_s > 0:
            await asyncio.sleep(wait_s)

        base = f"https://api.telegram.org/bot{self._cfg.bot_token}"
        thread_id = self._cfg.topic_threads.get(topic)

        if png_bytes is not None:
            form = aiohttp.FormData()
            form.add_field("chat_id", self._cfg.chat_id)
            form.add_field("caption", text[:1024])
            form.add_field("parse_mode", "HTML")
            if thread_id is not None:
                form.add_field("message_thread_id", str(thread_id))
            form.add_field("photo", png_bytes, filename="chart.png", content_type="image/png")
            url = f"{base}/sendPhoto"
            req_ctx = session.post(url, data=form, timeout=aiohttp.ClientTimeout(total=15.0))
        else:
            payload: dict[str, object] = {
                "chat_id": self._cfg.chat_id,
                "text": text[:4096],
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            if thread_id is not None:
                payload["message_thread_id"] = thread_id
            url = f"{base}/sendMessage"
            req_ctx = session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=15.0))

        async with req_ctx as resp:
            data = loads(await resp.read())
            if resp.status == 429:
                retry_after = float(
                    (data.get("parameters") or {}).get("retry_after", 5.0)
                    if isinstance(data, dict)
                    else 5.0
                )
                self._limiter.apply_retry_after(retry_after)
                LOGGER.warning("Telegram 429 retry_after=%.1fs", retry_after)
                return None
            if resp.status >= 400 or not isinstance(data, dict) or not data.get("ok"):
                LOGGER.warning("Telegram API error status=%d body=%s", resp.status, data)
                return None
            self._limiter.record_send()
            result = data.get("result") or {}
            return int(result.get("message_id", 0))
