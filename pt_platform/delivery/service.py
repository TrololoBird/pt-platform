"""Delivery runner: Uvicorn web terminal + optional background Telegram alert dispatcher."""

from __future__ import annotations

import asyncio
import logging
import os

import aiohttp
import uvicorn

from pt_platform.config import DEFAULT_ENV_PATH, PlatformConfig, _parse_env_file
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
)
from pt_platform.delivery.web_api import create_app

LOGGER = logging.getLogger("pt_platform.delivery.service")

_SEVERITY_MAP = {"P0": PRIORITY_P0, "P1": PRIORITY_P1, "P2": PRIORITY_P2}
_VALID_TOPICS: set[str] = {
    "signals",
    "liquidity_radar",
    "orderbook",
    "divergences",
    "spot_bottom",
    "system",
}


def _load_telegram_config() -> TelegramConfig | None:
    env_map = _parse_env_file(DEFAULT_ENV_PATH)

    def _get(k: str) -> str:
        return os.environ.get(k) or env_map.get(k) or ""

    token = _get("TELEGRAM_BOT_TOKEN")
    chat_id = _get("TELEGRAM_CHAT_ID") or _get("TELEGRAM_CHANNEL_ID")
    if not token or not chat_id:
        return None

    def _opt_int(k: str) -> int | None:
        raw = _get(k)
        return int(raw) if raw.isdigit() else None

    threads: dict[TopicName, int | None] = {
        "signals": _opt_int("TELEGRAM_TOPIC_SIGNALS"),
        "liquidity_radar": _opt_int("TELEGRAM_TOPIC_LIQUIDITY"),
        "orderbook": _opt_int("TELEGRAM_TOPIC_ORDERBOOK"),
        "divergences": _opt_int("TELEGRAM_TOPIC_DIVERGENCES"),
        "spot_bottom": _opt_int("TELEGRAM_TOPIC_SPOT_BOTTOM"),
        "system": _opt_int("TELEGRAM_TOPIC_SYSTEM"),
    }
    return TelegramConfig(bot_token=token, chat_id=chat_id, topic_threads=threads)


def _drain_market_alerts(runtime: DeliveryRuntime, tg: TelegramDispatcher) -> int:
    """Drain all new alerts from market.db by monotonic rowid > cursor (zero lost tails)."""
    cursor = int(tg.get_state("last_alert_rowid") or "0")
    enqueued = 0
    while True:
        rows = runtime.market_pool.fetchall(
            """
            SELECT rowid AS rid, alert_id, symbol, tf, module, severity, title, body
            FROM alerts
            WHERE rowid > ?
            ORDER BY rowid ASC
            LIMIT 100;
            """,
            (cursor,),
        )
        if not rows:
            break
        for r in rows:
            rid = int(r["rid"])
            mod = str(r["module"])
            topic: TopicName = mod if mod in _VALID_TOPICS else "signals"  # type: ignore[assignment]
            prio = _SEVERITY_MAP.get(str(r["severity"]), PRIORITY_P1)
            text = f"<b>{r['title']}</b>\n{r['body']}"
            photo_tag = f"{r['symbol']}|{r['tf']}" if prio == PRIORITY_P1 else None
            if tg.enqueue(
                topic=topic,
                text=text,
                priority=prio,
                dedup_key=str(r["alert_id"]),
                photo_path=photo_tag,
                state_key="last_alert_rowid",
                state_value=str(rid),
            ):
                enqueued += 1
            cursor = rid
        if len(rows) < 100:
            break
    return enqueued


def _drain_oms_p0_events(runtime: DeliveryRuntime, tg: TelegramDispatcher) -> int:
    """Drain P0/P1 OMS events from execution.db (mode=ro) into Telegram priority queue."""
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
            header = f"🚨 {sev} {r['event_type']}" + (f" | {sym}" if sym else "")
            if tg.enqueue(
                topic="system",
                text=f"<b>{header}</b>\n{r['message']}",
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


async def _telegram_alert_loop(
    runtime: DeliveryRuntime,
    tg_cfg: TelegramConfig,
    stop_evt: asyncio.Event,
) -> None:
    """Share the single delivery.db DBWriter to drain market alerts + execution P0 events."""
    tg = TelegramDispatcher(runtime.delivery_writer, tg_cfg)
    renderer = AsyncChartRenderer()
    last_mkt_dv = -1
    last_ex_dv = -1

    try:
        async with aiohttp.ClientSession() as session:
            while not stop_evt.is_set():
                try:
                    mkt_dv = runtime.market_pool.data_version()
                    if mkt_dv != last_mkt_dv:
                        last_mkt_dv = mkt_dv
                        _drain_market_alerts(runtime, tg)

                    if runtime.execution_pool is not None:
                        ex_dv = runtime.execution_pool.data_version()
                        if ex_dv != last_ex_dv:
                            last_ex_dv = ex_dv
                            _drain_oms_p0_events(runtime, tg)

                    due = tg.fetch_due_outbox(limit=20)
                    if due:
                        for ids, topic_str, text, prio in batch_p2_messages(due):
                            topic_lit: TopicName = (
                                topic_str if topic_str in _VALID_TOPICS else "signals"  # type: ignore[assignment]
                            )
                            png_bytes: bytes | None = None
                            first_item = next((i for i in due if i.id == ids[0]), None)
                            if (
                                prio == PRIORITY_P1
                                and first_item is not None
                                and first_item.photo_path
                                and "|" in first_item.photo_path
                            ):
                                sym, tf = first_item.photo_path.split("|", 1)
                                try:
                                    series = runtime.load_series(sym, tf, 260)
                                    req = ChartRenderRequest(
                                        symbol=sym,
                                        tf=tf,
                                        title=f"PT {topic_str}",
                                        ohlcv=series.ohlcv,
                                    )
                                    png_bytes = await renderer.render_png(req, timeout_s=2.0)
                                except Exception as exc:
                                    LOGGER.debug("Chart render skipped for %s %s: %s", sym, tf, exc)

                            msg_id = await tg.send_via_bot_api(
                                session,
                                topic=topic_lit,
                                text=text,
                                png_bytes=png_bytes,
                            )
                            if msg_id is not None:
                                tg.mark_sent(ids, msg_id)
                            else:
                                tg.mark_retry(ids, delay_s=10.0)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOGGER.warning("Telegram alert loop error: %s", exc)
                await asyncio.sleep(5.0)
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
