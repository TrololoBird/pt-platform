"""pt-delivery service runner: FastAPI web terminal + single-writer Telegram alert worker."""

from __future__ import annotations

import asyncio
import logging
import os
import time

import aiohttp
import uvicorn

from pt_platform.config import PlatformConfig
from pt_platform.delivery.chart_png import AsyncChartRenderer, ChartRenderRequest
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.telegram import (
    PRIORITY_P0,
    PRIORITY_P1,
    PRIORITY_P2,
    TelegramConfig,
    TelegramDispatcher,
    TopicName,
    batch_p2_messages,
    truncate_safe_html,
)
from pt_platform.delivery.web_api import create_app

LOGGER = logging.getLogger("pt_platform.delivery.service")

_SEVERITY_MAP: dict[str, int] = {"P0": PRIORITY_P0, "P1": PRIORITY_P1, "P2": PRIORITY_P2}
_VALID_TOPICS: set[str] = {"signals", "divergences", "spot_bottom", "orders", "system"}


def _opt_int(name: str) -> int | None:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _load_telegram_config() -> TelegramConfig | None:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        return None
    threads: dict[TopicName, int | None] = {
        "signals": _opt_int("TELEGRAM_TOPIC_SIGNALS"),
        "divergences": _opt_int("TELEGRAM_TOPIC_DIVERGENCES"),
        "spot_bottom": _opt_int("TELEGRAM_TOPIC_SPOT_BOTTOM"),
        "orders": _opt_int("TELEGRAM_TOPIC_ORDERS"),
        "system": _opt_int("TELEGRAM_TOPIC_SYSTEM"),
    }
    return TelegramConfig(bot_token=token, chat_id=chat_id, topic_threads=threads)


def _drain_market_alerts(runtime: DeliveryRuntime, tg: TelegramDispatcher) -> int:
    """Drain all new alerts from market.db strictly by monotonic seq_id > cursor."""
    cursor = int(tg.get_state("last_alert_seq_id") or "0")
    enqueued = 0
    while True:
        rows = runtime.market_pool.fetchall(
            """
            SELECT seq_id, alert_id, plan_id, symbol, tf, module, severity,
                   title, body, expires_at_ms
            FROM alerts
            WHERE seq_id > ?
            ORDER BY seq_id ASC
            LIMIT 100;
            """,
            (cursor,),
        )
        if not rows:
            break
        for r in rows:
            sid = int(r["seq_id"])
            mod = str(r["module"])
            topic: TopicName = mod if mod in _VALID_TOPICS else "signals"  # type: ignore[assignment]
            prio = _SEVERITY_MAP.get(str(r["severity"]), PRIORITY_P1)
            text = truncate_safe_html(str(r["title"]), str(r["body"]), max_len=1000)
            exp_ms = int(r["expires_at_ms"] or 0)
            plan_id = str(r["plan_id"] or "")
            photo_tag = f"{r['symbol']}|{r['tf']}|{plan_id}" if prio == PRIORITY_P1 else None
            if tg.enqueue(
                topic=topic,
                text=text,
                priority=prio,
                dedup_key=str(r["alert_id"]),
                photo_path=photo_tag,
                expires_at_ms=exp_ms,
                state_key="last_alert_seq_id",
                state_value=str(sid),
            ):
                enqueued += 1
            cursor = sid
        if len(rows) < 100:
            break
    return enqueued


def _drain_oms_p0_events(runtime: DeliveryRuntime, tg: TelegramDispatcher) -> int:
    """Drain P0/P1 OMS events from execution.db (mode=ro) into Telegram priority queue."""
    runtime.ensure_execution_pool()
    if runtime.execution_pool is None:
        return 0
    cursor = int(tg.get_state("last_oms_event_id") or "0")
    enqueued = 0
    while True:
        try:
            rows = runtime.execution_pool.fetchall(
                """
                SELECT id, severity, event_type, symbol, message
                FROM oms_events
                WHERE id > ?
                ORDER BY id ASC
                LIMIT 100;
                """,
                (cursor,),
            )
        except Exception:
            break
        if not rows:
            break
        for r in rows:
            eid = int(r["id"])
            sev = str(r["severity"])
            prio = _SEVERITY_MAP.get(sev, PRIORITY_P0)
            sym = str(r["symbol"] or "")
            header = f"{sev} {r['event_type']}" + (f" | {sym}" if sym else "")
            text = truncate_safe_html(header, str(r["message"]), max_len=3500)
            if tg.enqueue(
                topic="system",
                text=text,
                priority=prio,
                dedup_key=f"oms_event_{eid}",
                state_key="last_oms_event_id",
                state_value=str(eid),
            ):
                enqueued += 1
            cursor = eid
        if len(rows) < 100:
            break
    return enqueued


async def _send_p0_immediately(
    runtime: DeliveryRuntime,
    tg: TelegramDispatcher,
    session: aiohttp.ClientSession,
) -> None:
    """Drain & send any P0 emergencies immediately without waiting for P1/P2/PNG."""
    await asyncio.to_thread(_drain_oms_p0_events, runtime, tg)
    p0_due = await asyncio.to_thread(tg.fetch_due_outbox, limit=10, max_priority=PRIORITY_P0)
    for item in p0_due:
        topic_lit: TopicName = (
            item.topic if item.topic in _VALID_TOPICS else "system"  # type: ignore[assignment]
        )
        msg_id, terminal = await tg.send_via_bot_api(
            session, topic=topic_lit, text=item.text, priority=PRIORITY_P0
        )
        if msg_id is not None:
            await asyncio.to_thread(tg.mark_sent, [item.id], msg_id)
        elif terminal:
            await asyncio.to_thread(tg.mark_failed, [item.id])
        else:
            await asyncio.to_thread(tg.mark_retry, [item.id], delay_s=5.0)


async def _telegram_alert_loop(
    runtime: DeliveryRuntime,
    tg_cfg: TelegramConfig,
    stop_evt: asyncio.Event,
) -> None:
    """Share the single delivery.db DBWriter; offload sync SQL/load to worker threads."""
    tg = TelegramDispatcher(runtime.delivery_writer, tg_cfg)
    renderer = AsyncChartRenderer()
    last_mkt_dv = -1

    try:
        async with aiohttp.ClientSession() as session:
            while not stop_evt.is_set():
                try:
                    await _send_p0_immediately(runtime, tg, session)

                    mkt_dv = await asyncio.to_thread(runtime.market_pool.data_version)
                    if mkt_dv != last_mkt_dv:
                        last_mkt_dv = mkt_dv
                        await asyncio.to_thread(_drain_market_alerts, runtime, tg)

                    due = await asyncio.to_thread(tg.fetch_due_outbox, limit=20)
                    if due:
                        for ids, topic_str, text, prio in batch_p2_messages(due):
                            if stop_evt.is_set():
                                break
                            # Interleave P0 check between every P1/P2 send
                            if prio > PRIORITY_P0:
                                await _send_p0_immediately(runtime, tg, session)
                            topic_lit: TopicName = (
                                topic_str
                                if topic_str in _VALID_TOPICS
                                else "signals"  # type: ignore[assignment]
                            )
                            first_item = next((i for i in due if i.id == ids[0]), None)
                            now_ms = int(time.time() * 1000)
                            if (
                                prio > PRIORITY_P0
                                and first_item is not None
                                and first_item.expires_at_ms > 0
                                and first_item.expires_at_ms <= now_ms
                            ):
                                await asyncio.to_thread(tg.expire_stale_outbox, now_ms)
                                continue

                            png_bytes: bytes | None = None
                            if (
                                prio == PRIORITY_P1
                                and first_item is not None
                                and first_item.photo_path
                                and "|" in first_item.photo_path
                            ):
                                parts = first_item.photo_path.split("|")
                                sym, tf = parts[0], parts[1]
                                plan_id = parts[2] if len(parts) > 2 and parts[2] else None
                                try:
                                    ohlcv, _, _ = await asyncio.to_thread(
                                        runtime.load_snapshot, sym, tf, 500
                                    )
                                    entry_p = sl_p = tp_p = None
                                    if plan_id:
                                        p_row = await asyncio.to_thread(
                                            runtime.market_pool.fetchone,
                                            "SELECT entry_price, sl_price, tp_price "
                                            "FROM trade_plans WHERE plan_id = ?;",
                                            (plan_id,),
                                        )
                                        if p_row is not None:
                                            entry_p = float(p_row["entry_price"])
                                            sl_p = float(p_row["sl_price"])
                                            tp_p = float(p_row["tp_price"])
                                    req = ChartRenderRequest(
                                        symbol=sym,
                                        tf=tf,
                                        title=f"PT {topic_str}",
                                        ohlcv=ohlcv,
                                        plan_id=plan_id,
                                        entry_price=entry_p,
                                        sl_price=sl_p,
                                        tp_price=tp_p,
                                    )
                                    png_bytes = await renderer.render_png(req, timeout_s=2.5)
                                except Exception as exc:
                                    LOGGER.debug("Chart render skipped for %s %s: %s", sym, tf, exc)

                            msg_id, terminal = await tg.send_via_bot_api(
                                session,
                                topic=topic_lit,
                                text=text,
                                priority=prio,
                                png_bytes=png_bytes,
                                expires_at_ms=first_item.expires_at_ms if first_item else 0,
                            )
                            if msg_id is not None:
                                await asyncio.to_thread(tg.mark_sent, ids, msg_id)
                            elif terminal:
                                await asyncio.to_thread(tg.mark_failed, ids)
                            else:
                                await asyncio.to_thread(tg.mark_retry, ids, delay_s=10.0)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOGGER.warning("Telegram alert loop error: %s", exc)
                await asyncio.sleep(3.0)
    finally:
        renderer.close()


async def run_delivery_service(config: PlatformConfig) -> None:
    """Start Uvicorn serving pt-delivery FastAPI app + optional Telegram worker (1 DBWriter)."""
    runtime = DeliveryRuntime(config)
    app = create_app(config, runtime=runtime)
    uv_cfg = uvicorn.Config(
        app,
        host=config.delivery.host,
        port=config.delivery.port,
        log_level=config.log_level.lower(),
        loop="uvloop",
        access_log=False,
    )
    server = uvicorn.Server(uv_cfg)
    stop_evt = asyncio.Event()
    tg_task: asyncio.Task[None] | None = None

    tg_cfg = _load_telegram_config()
    if tg_cfg is not None:
        tg_task = asyncio.create_task(
            _telegram_alert_loop(runtime, tg_cfg, stop_evt),
            name="telegram-alerts",
        )
        LOGGER.info("Telegram alert worker enabled for chat_id=%s", tg_cfg.chat_id)
    else:
        LOGGER.info("Telegram credentials not configured; alert worker idle")

    LOGGER.info(
        "Starting pt-delivery on http://%s:%d",
        config.delivery.host,
        config.delivery.port,
    )
    try:
        await server.serve()
    finally:
        stop_evt.set()
        if tg_task is not None:
            tg_task.cancel()
            await asyncio.gather(tg_task, return_exceptions=True)
        runtime.close()
