"""Telegram Bot API dispatcher with SQLite outbox, P0 reserve quota, TTL check & HTML safety.

Design invariants:
- Single-writer ownership: writes exclusively to data/delivery.db (tg_outbox, tg_state).
- Rate limit: <= 16 msg/min with dedicated P0 reserve slots so OMS emergencies never wait.
- TTL check: expires_at_ms checked both on enqueue and right before send.
- Safe HTML escaping & truncation without breaking tags.
- Transient (429/5xx) vs terminal (400/403) error handling.
"""

from __future__ import annotations

import asyncio
import html
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Literal

import aiohttp

from pt_platform.core.json_codec import JSONDecodeError, loads
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import DELIVERY_SCHEMA_SQL, migrate_delivery_schema

LOGGER = logging.getLogger("pt_platform.delivery.telegram")

TopicName = Literal[
    "signals", "liquidity_radar", "orderbook", "divergences", "spot_bottom", "orders", "system"
]
SendOutcome = Literal["SENT", "RETRY", "EXPIRED", "FAILED"]

PRIORITY_P0 = 0
PRIORITY_P1 = 1
PRIORITY_P2 = 2


def escape_html(text: str) -> str:
    """Escape dynamic text safely for Telegram HTML parse_mode."""
    return html.escape(text, quote=False)


def _escaped_prefix(raw: str, budget: int) -> str:
    if budget <= 0:
        return ""
    escaped = escape_html(raw)
    if len(escaped) <= budget:
        return escaped
    lo, hi = 0, min(len(raw), budget)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if len(escape_html(raw[:mid])) < budget:
            lo = mid
        else:
            hi = mid - 1
    return escape_html(raw[:lo]) + "…"


def truncate_safe_html(title: str, body: str, *, max_len: int = 1000) -> str:
    """Reserve space for the body and keep both tags and entities intact."""
    if max_len < 10:
        return _escaped_prefix(title, max_len)
    available = max_len - len("<b></b>\n")
    title_budget = available - min(32, available // 2) if body else available
    prefix = "<b>" + _escaped_prefix(title, title_budget) + "</b>\n"
    return prefix + _escaped_prefix(body, max_len - len(prefix))


def _bounded_message(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    # Oversized historical outbox messages can contain multiple formatted blocks.
    return _escaped_prefix(html.unescape(text.replace("<b>", "").replace("</b>", "")), limit)


@dataclass(frozen=True, slots=True)
class TelegramConfig:
    """Bot credentials and optional Supergroup Forum topic thread IDs."""

    bot_token: str
    chat_id: str
    topic_threads: dict[TopicName, int | None] = field(default_factory=dict)
    max_msg_per_min: int = 16
    p0_reserve_slots: int = 3


@dataclass(frozen=True, slots=True)
class OutboxItem:
    """Row from delivery.db tg_outbox."""

    id: int
    dedup_key: str | None
    topic: str
    priority: int
    text: str
    photo_path: str | None
    attempts: int
    expires_at_ms: int = 0


class SlidingWindowRateLimiter:
    """60-second sliding-window limiter with dedicated reserve quota for P0 emergencies."""

    def __init__(
        self,
        *,
        max_per_window: int = 16,
        window_s: float = 60.0,
        p0_reserve: int = 0,
    ) -> None:
        self._max = max(max_per_window, 1)
        self._window_s = float(window_s)
        self._p0_reserve = min(max(p0_reserve, 0), self._max - 1)
        self._min_interval_s = 1.0
        self._sent_times: deque[float] = deque()
        self._retry_after_until: float = 0.0

    def _prune(self, now: float) -> None:
        cutoff = now - self._window_s
        while self._sent_times and self._sent_times[0] <= cutoff:
            self._sent_times.popleft()

    def apply_retry_after(self, retry_after_s: float, *, now_s: float | None = None) -> None:
        t = time.monotonic() if now_s is None else now_s
        self._retry_after_until = max(self._retry_after_until, t + max(retry_after_s, 1.0))

    def wait_time_s(self, *, priority: int = PRIORITY_P1, now_s: float | None = None) -> float:
        t = time.monotonic() if now_s is None else now_s
        self._prune(t)
        wait_ra = max(self._retry_after_until - t, 0.0)
        wait_pace = (
            max((self._sent_times[-1] + self._min_interval_s) - t, 0.0)
            if self._sent_times and priority != PRIORITY_P0
            else 0.0
        )
        cap = self._max if priority == PRIORITY_P0 else max(self._max - self._p0_reserve, 1)
        if len(self._sent_times) < cap:
            return max(wait_ra, wait_pace)
        # Wait until enough timestamps expire so len(self._sent_times) < cap
        idx = len(self._sent_times) - cap
        wait_win = max((self._sent_times[idx] + self._window_s) - t, 0.0)
        return max(wait_ra, wait_pace, wait_win)

    def record_send(self, *, now_s: float | None = None) -> None:
        t = time.monotonic() if now_s is None else now_s
        self._prune(t)
        self._sent_times.append(t)


def batch_p2_messages(
    items: list[OutboxItem],
    *,
    max_chars: int = 3600,
) -> list[tuple[list[int], str, str, int]]:
    """Group P2 alerts by topic into batched messages; keep P0/P1 messages unbatched."""
    ready: list[tuple[list[int], str, str, int]] = []
    p2_by_topic: dict[str, list[OutboxItem]] = {}

    for item in items:
        if item.priority <= PRIORITY_P1 or item.photo_path is not None:
            ready.append(([item.id], item.topic, item.text, item.priority))
        else:
            p2_by_topic.setdefault(item.topic, []).append(item)

    for topic, group in p2_by_topic.items():
        cur_ids: list[int] = []
        cur_lines: list[str] = []
        cur_len = 0
        for item in group:
            line = item.text.strip()
            if cur_lines and cur_len + len(line) + 2 > max_chars:
                ready.append((cur_ids, topic, "\n\n".join(cur_lines), PRIORITY_P2))
                cur_ids = []
                cur_lines = []
                cur_len = 0
            cur_ids.append(item.id)
            cur_lines.append(line)
            cur_len += len(line) + 2
        if cur_ids:
            ready.append((cur_ids, topic, "\n\n".join(cur_lines), PRIORITY_P2))

    ready.sort(key=lambda entry: entry[3])
    return ready


class TelegramDispatcher:
    """Persistent outbox dispatcher (writes strictly to data/delivery.db)."""

    def __init__(self, writer: DBWriter, config: TelegramConfig) -> None:
        self._writer = writer
        self._writer.init_schema(DELIVERY_SCHEMA_SQL, migrate_fn=migrate_delivery_schema)
        self._cfg = config
        self._limiter = SlidingWindowRateLimiter(
            max_per_window=config.max_msg_per_min,
            p0_reserve=config.p0_reserve_slots,
        )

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
        expires_at_ms: int = 0,
        state_key: str | None = None,
        state_value: str | None = None,
    ) -> bool:
        """Insert into tg_outbox (optionally advancing a tg_state cursor atomically)."""
        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            inserted = False
            # Do not enqueue already-expired items (still advance cursor atomically)
            is_expired = 0 < expires_at_ms <= now_ms
            if not is_expired:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO tg_outbox (
                        dedup_key, topic, priority, text, photo_path, expires_at_ms,
                        status, attempts, next_retry_ms, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, 'PENDING', 0, 0, ?);
                    """,
                    (
                        dedup_key,
                        topic,
                        int(priority),
                        text,
                        photo_path,
                        int(expires_at_ms),
                        now_ms,
                    ),
                )
                inserted = cur.rowcount == 1
            if state_key is not None and state_value is not None:
                conn.execute(
                    "INSERT OR REPLACE INTO tg_state (key, value, updated_at_ms) VALUES (?, ?, ?);",
                    (state_key, state_value, now_ms),
                )
            return inserted

    def expire_stale_outbox(self, now_ms: int) -> int:
        """Mark expired pending messages as EXPIRED before sending."""
        with self._writer.transaction() as conn:
            cur = conn.execute(
                """
                UPDATE tg_outbox
                SET status = 'EXPIRED'
                WHERE status = 'PENDING' AND expires_at_ms > 0
                  AND expires_at_ms <= ?;
                """,
                (now_ms,),
            )
            return cur.rowcount if cur.rowcount > 0 else 0

    def fetch_due_outbox(
        self, *, limit: int = 20, min_priority: int = PRIORITY_P0, max_priority: int = PRIORITY_P2
    ) -> list[OutboxItem]:
        now_ms = int(time.time() * 1000)
        self.expire_stale_outbox(now_ms)
        rows = self._writer.fetchall(
            """
            SELECT id, dedup_key, topic, priority, text, photo_path, attempts, expires_at_ms
            FROM tg_outbox
            WHERE status = 'PENDING' AND next_retry_ms <= ? AND priority BETWEEN ? AND ?
            ORDER BY priority ASC, id ASC LIMIT ?;
            """,
            (now_ms, min_priority, max_priority, limit),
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
                expires_at_ms=int(r["expires_at_ms"] or 0),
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

    def mark_failed(self, ids: list[int]) -> None:
        with self._writer.transaction() as conn:
            conn.executemany(
                "UPDATE tg_outbox SET status = 'FAILED', attempts = attempts + 1 WHERE id = ?;",
                [(i,) for i in ids],
            )

    def mark_expired(self, ids: list[int]) -> None:
        if not ids:
            return
        with self._writer.transaction() as conn:
            conn.executemany(
                "UPDATE tg_outbox SET status = 'EXPIRED' WHERE id = ? AND status = 'PENDING';",
                [(i,) for i in ids],
            )

    def init_cursor_if_missing(self, key: str, value: str) -> bool:
        """Atomically set initial cursor only when not already present in tg_state."""
        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO tg_state (key, value, updated_at_ms) VALUES (?, ?, ?);",
                (key, value, now_ms),
            )
            return cur.rowcount == 1

    def set_state(self, key: str, value: str) -> None:
        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO tg_state (key, value, updated_at_ms) VALUES (?, ?, ?);",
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
    ) -> tuple[int | None, SendOutcome]:
        """Perform one HTTP attempt after the dispatcher reserves a slot."""
        base = f"https://api.telegram.org/bot{self._cfg.bot_token}"
        thread_id = self._cfg.topic_threads.get(topic)

        if png_bytes is not None:
            form = aiohttp.FormData()
            form.add_field("chat_id", self._cfg.chat_id)
            form.add_field("caption", _bounded_message(text, 1024))
            form.add_field("parse_mode", "HTML")
            if thread_id is not None:
                form.add_field("message_thread_id", str(thread_id))
            form.add_field("photo", png_bytes, filename="chart.png", content_type="image/png")
            url = f"{base}/sendPhoto"
            req_ctx = session.post(url, data=form, timeout=aiohttp.ClientTimeout(total=15.0))
        else:
            payload: dict[str, object] = {
                "chat_id": self._cfg.chat_id,
                "text": _bounded_message(text, 4096),
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            if thread_id is not None:
                payload["message_thread_id"] = thread_id
            url = f"{base}/sendMessage"
            req_ctx = session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=15.0))

        async with req_ctx as resp:
            if resp.status in (400, 401, 403, 404):
                desc = ""
                try:
                    err_body = await resp.read()
                    parsed_err = loads(err_body)
                    if isinstance(parsed_err, dict):
                        desc = str(parsed_err.get("description") or "")[:200]
                except (aiohttp.ClientError, ValueError, TypeError):
                    desc = ""
                LOGGER.error("Telegram terminal HTTP %d: %s", resp.status, desc)
                return None, "FAILED"
            data = loads(await resp.read())
            if resp.status == 429:
                retry_after = float(
                    (data.get("parameters") or {}).get("retry_after", 5.0)
                    if isinstance(data, dict)
                    else 5.0
                )
                self._limiter.apply_retry_after(retry_after)
                LOGGER.warning("Telegram 429 retry_after=%.1fs", retry_after)
                return None, "RETRY"
            if resp.status >= 500 or not isinstance(data, dict) or not data.get("ok"):
                LOGGER.warning("Telegram transient HTTP %d: %s", resp.status, data)
                return None, "RETRY"
            res = data.get("result") or {}
            msg_id = int(res.get("message_id", 0)) if isinstance(res, dict) else 0
            return msg_id, "SENT"

    async def dispatch_attempt(
        self,
        session: aiohttp.ClientSession,
        *,
        items: list[OutboxItem],
        topic: TopicName,
        png_bytes: bytes | None = None,
        retry_delay_s: float = 10.0,
    ) -> SendOutcome:
        """Rebuild the live batch after rendering and on every retry, including HTTP 429."""
        while items:
            now = int(time.time() * 1000)
            expired = [it.id for it in items if 0 < it.expires_at_ms <= now]
            if not expired:
                break
            items = [it for it in items if it.id not in expired]
            await asyncio.to_thread(self.mark_expired, expired)
        if not items:
            return "EXPIRED"

        ids = [it.id for it in items]
        priority = items[0].priority
        wait = self._limiter.wait_time_s(priority=priority)
        if wait > 0:
            await asyncio.to_thread(self.mark_retry, ids, delay_s=wait)
            return "RETRY"

        # Both priority lanes share the event loop. Reserve before yielding to HTTP.
        self._limiter.record_send()
        try:
            msg_id, outcome = await self.send_via_bot_api(
                session,
                topic=topic,
                text="\n\n".join(it.text.strip() for it in items),
                png_bytes=png_bytes,
            )
        except (aiohttp.ClientError, TimeoutError, JSONDecodeError) as exc:
            LOGGER.warning("Telegram transport failure (%s)", type(exc).__name__)
            msg_id, outcome = None, "RETRY"
        if outcome == "SENT" and msg_id is not None:
            await asyncio.to_thread(self.mark_sent, ids, msg_id)
        elif outcome == "FAILED":
            await asyncio.to_thread(self.mark_failed, ids)
        else:
            delay = max(retry_delay_s, self._limiter.wait_time_s(priority=priority))
            await asyncio.to_thread(self.mark_retry, ids, delay_s=delay)
        return outcome
