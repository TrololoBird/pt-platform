"""pt-delivery service runner: FastAPI web terminal + single-writer Telegram alert worker."""

from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import time
from dataclasses import replace
from typing import cast

import aiohttp
import uvicorn
from fastapi import HTTPException

from pt_platform.config import PlatformConfig
from pt_platform.core.json_codec import dumps_str, loads
from pt_platform.core.types import TF_MS, MarketKind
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
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import LiquidityZone
from pt_platform.storage.db import ReadOnlyPool
from pt_platform.storage.market_store import load_frvp_source_bars
from pt_platform.storage.structural_zones import load_active_structural_zones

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


def _init_alert_cursor_safe(runtime: DeliveryRuntime, tg: TelegramDispatcher) -> None:
    """Anchor missing cursor at MAX(seq_id); reset to 0 if market.db was recreated."""
    row = runtime.market_pool.fetchone("SELECT COALESCE(MAX(seq_id), 0) AS mx FROM alerts;")
    mx = int(row["mx"]) if row is not None else 0
    raw = tg.get_state("last_alert_seq_id")
    if raw is None:
        if tg.init_cursor_if_missing("last_alert_seq_id", str(mx)):
            LOGGER.info("Initialized Telegram last_alert_seq_id cursor to %d (skipped archive)", mx)
        return
    try:
        cur = int(raw)
    except ValueError:
        cur = mx + 1
    if cur > mx:
        LOGGER.warning("Alert cursor %s ahead of max seq_id %d; resetting to 0", raw, mx)
        tg.set_state("last_alert_seq_id", "0")


def _drain_market_alerts(runtime: DeliveryRuntime, tg: TelegramDispatcher) -> int:
    """Drain all new alerts from market.db strictly by monotonic seq_id > cursor."""
    _init_alert_cursor_safe(runtime, tg)
    cursor = int(tg.get_state("last_alert_seq_id") or "0")
    enqueued = 0
    while True:
        rows = runtime.market_pool.fetchall(
            """
            SELECT seq_id, alert_id, plan_id, symbol, tf, module, severity,
                   title, body, bar_ts, expires_at_ms, created_at_ms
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
            topic: TopicName = cast(TopicName, mod) if mod in _VALID_TOPICS else "signals"
            prio = _SEVERITY_MAP.get(str(r["severity"]), PRIORITY_P1)
            text = truncate_safe_html(str(r["title"]), str(r["body"]), max_len=1000)
            exp_ms = int(r["expires_at_ms"] or 0)
            if not exp_ms:
                if topic == "signals":
                    # Delivery freshness is independent of the lifetime of the limit plan.
                    exp_ms = int(r["created_at_ms"]) + TF_MS["15m"]
                elif topic == "divergences":
                    exp_ms = int(r["created_at_ms"]) + TF_MS["1h"]
                elif topic == "spot_bottom":
                    exp_ms = int(r["created_at_ms"]) + TF_MS["1d"]
            plan_id = str(r["plan_id"] or "") or None
            bar_open_ms = int(r["bar_ts"] or 0)
            market: MarketKind = "spot" if mod == "spot_bottom" else "futures"
            photo_tag: str | None = None
            if prio == PRIORITY_P1:
                photo_tag = dumps_str(
                    {
                        "market": market,
                        "symbol": str(r["symbol"]),
                        "tf": str(r["tf"]),
                        "bar_open_ms": bar_open_ms,
                        "plan_id": plan_id,
                    }
                )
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


def _is_unresolved_oms_p0(
    pool: object,
    event_type: str,
    sym: str,
    created_ms: int,
) -> bool:
    """Return True when an older OMS P0 event still has active unresolved DB evidence."""
    if not isinstance(pool, ReadOnlyPool):
        return False

    hb = pool.fetchone(
        "SELECT auth_locked, reconciled, last_reconcile_ms FROM executor_heartbeat WHERE id = 1;"
    )
    if hb is not None:
        auth_locked = bool(hb[0])
        reconciled = bool(hb[1])
        last_rec_ms = int(hb[2] or 0)
        if auth_locked and event_type == "AUTH_P0":
            return True
        if not reconciled and (last_rec_ms == 0 or last_rec_ms <= created_ms):
            return True

    if (
        pool.fetchone(
            """SELECT 1 FROM orders
               WHERE owner='BOT'
                 AND (protection_pending = 1 OR status IN ('IN_FLIGHT', 'QUEUED'))
                 AND (? = '' OR symbol = ?)
               LIMIT 1;""",
            (sym, sym),
        )
        is not None
    ):
        return True

    return (
        pool.fetchone(
            """SELECT 1 FROM positions
               WHERE amount > 0 AND origin = 'UNKNOWN'
                 AND (? = '' OR symbol = ?)
               LIMIT 1;""",
            (sym, sym),
        )
        is not None
    )


def _format_oms_event_text(
    severity: str,
    event_type: str,
    symbol: str,
    message: str,
) -> str:
    header = f"{severity} {event_type}" + (f" | {symbol}" if symbol else "")
    return truncate_safe_html(header, message, max_len=3500)


def _recover_old_oms_p0(pool: ReadOnlyPool, tg: TelegramDispatcher, cutoff_ms: int) -> int:
    recovered = 0
    old_p0_rows = pool.fetchall_tuples(
        """
        SELECT id, severity, event_type, symbol, message, created_at_ms
        FROM oms_events
        WHERE created_at_ms < ? AND severity = 'P0'
        ORDER BY id ASC;
        """,
        (cutoff_ms,),
    )
    for eid_raw, sev_raw, evt_raw, sym_raw, msg_raw, created_raw in old_p0_rows:
        evt_type = str(evt_raw or "")
        sym = str(sym_raw or "")
        created_ms = int(created_raw or 0)
        if not _is_unresolved_oms_p0(pool, evt_type, sym, created_ms):
            continue
        eid = int(eid_raw)
        if tg.enqueue(
            topic="system",
            text=_format_oms_event_text(str(sev_raw), evt_type, sym, str(msg_raw)),
            priority=PRIORITY_P0,
            dedup_key=f"oms_event_{eid}_{created_ms}",
        ):
            recovered += 1
    row = pool.fetchone(
        "SELECT COALESCE(MAX(id), 0) FROM oms_events WHERE created_at_ms < ?;",
        (cutoff_ms,),
    )
    if row is not None:
        tg.init_cursor_if_missing("last_oms_event_id", str(int(row[0])))
    return recovered


def _init_oms_cursor_safe(runtime: DeliveryRuntime, tg: TelegramDispatcher) -> int:
    pool = runtime.execution_pool
    if pool is None:
        return 0
    raw = tg.get_state("last_oms_event_id")
    if raw is None:
        cutoff_ms = int(time.time() * 1000) - 120_000
        return _recover_old_oms_p0(pool, tg, cutoff_ms)
    mx_row = pool.fetchone("SELECT COALESCE(MAX(id), 0) FROM oms_events;")
    mx = int(mx_row[0]) if mx_row is not None else 0
    try:
        cur = int(raw)
    except ValueError:
        cur = mx + 1
    if cur > mx:
        LOGGER.warning("OMS event cursor %s ahead of max id %d; resetting to 0", raw, mx)
        tg.set_state("last_oms_event_id", "0")
    return 0


def _drain_oms_p0_events(runtime: DeliveryRuntime, tg: TelegramDispatcher) -> int:
    """Drain P0/P1 OMS events from execution.db (mode=ro) into Telegram priority queue."""
    runtime.ensure_execution_pool()
    if runtime.execution_pool is None:
        runtime.tg_worker_status["oms_events_error"] = ""
        return 0
    try:
        enqueued = _init_oms_cursor_safe(runtime, tg)
    except sqlite3.Error as exc:
        LOGGER.warning("OMS cursor init failed: %s", exc)
        runtime.tg_worker_status["oms_events_error"] = str(exc)
        return 0
    cursor = int(tg.get_state("last_oms_event_id") or "0")
    while True:
        try:
            rows = runtime.execution_pool.fetchall_tuples(
                """
                SELECT id, severity, event_type, symbol, message, created_at_ms
                FROM oms_events
                WHERE id > ?
                ORDER BY id ASC
                LIMIT 100;
                """,
                (cursor,),
            )
            runtime.tg_worker_status["oms_events_error"] = ""
        except sqlite3.Error as exc:
            LOGGER.warning("OMS event poll failed: %s", exc)
            runtime.tg_worker_status["oms_events_error"] = str(exc)
            break
        if not rows:
            break
        pending_skip_eid: int | None = None
        for eid_raw, sev_raw, evt_raw, sym_raw, msg_raw, created_raw in rows:
            eid = int(eid_raw)
            sev = str(sev_raw)
            if sev not in ("P0", "P1"):
                pending_skip_eid = eid
                cursor = eid
                continue
            if pending_skip_eid is not None:
                tg.set_state("last_oms_event_id", str(pending_skip_eid))
                pending_skip_eid = None
            prio = _SEVERITY_MAP[sev]
            text = _format_oms_event_text(sev, str(evt_raw or ""), str(sym_raw or ""), str(msg_raw))
            created_ms = int(created_raw or 0)
            if tg.enqueue(
                topic="system",
                text=text,
                priority=prio,
                dedup_key=f"oms_event_{eid}_{created_ms}",
                state_key="last_oms_event_id",
                state_value=str(eid),
            ):
                enqueued += 1
            cursor = eid
        if pending_skip_eid is not None:
            tg.set_state("last_oms_event_id", str(pending_skip_eid))
        if len(rows) < 100:
            break
    return enqueued


def _load_chart_request(runtime: DeliveryRuntime, raw: str, topic: TopicName) -> ChartRenderRequest:
    key = loads(raw)
    market: MarketKind = "spot" if topic == "spot_bottom" else "futures"
    if not isinstance(key, dict) or key.get("market") != market:
        raise ValueError("Invalid chart market")
    symbol, tf, bar = key["symbol"], key["tf"], key["bar_open_ms"]
    if not symbol or tf not in TF_MS or type(bar) is not int or bar <= 0:
        raise ValueError("Missing chart event coordinates")
    if market == "spot" and tf != "1d":
        raise ValueError("Spot bottom requires a daily chart")
    ohlcv, pairs, _ = runtime.load_snapshot(
        symbol,
        tf,
        market=market,
        as_of_open_ts=bar,
    )
    plan_id = key.get("plan_id")
    entry = sl = tp = tp1 = None
    if plan_id:
        row = runtime.market_pool.fetchone(
            "SELECT entry_price, sl_price, tp_price, meta_json FROM trade_plans "
            "WHERE plan_id = ? AND symbol = ? AND tf = ? AND strategy_bar_ts = ?;",
            (plan_id, symbol, tf, bar),
        )
        if row is None:
            raise ValueError("No matching plan for alert bar")
        entry, sl, tp = float(row["entry_price"]), float(row["sl_price"]), float(row["tp_price"])
        meta = loads(row["meta_json"]) if row["meta_json"] else {}
        if isinstance(meta, dict):
            raw_tp1 = meta.get("tp1_price")
            if isinstance(raw_tp1, (int, float)) and not isinstance(raw_tp1, bool) and raw_tp1 > 0:
                tp1 = float(raw_tp1)
    tick_size = 0.0
    vol_bars: OHLCVArrays | None = None
    vol_tf = ""
    aged_zones: tuple[LiquidityZone, ...] = ()
    if market == "futures" and len(ohlcv) > 0:
        inst_row = runtime.market_pool.fetchone(
            "SELECT tick_size FROM instruments WHERE symbol = ?;", (symbol,)
        )
        if inst_row is not None and inst_row[0]:
            tick_size = float(inst_row[0])
        bar_close_ts = (
            int(ohlcv.close_ts[-1])
            if ohlcv.close_ts is not None
            else int(ohlcv.open_ts[-1]) + TF_MS[tf] - 1
        )
        if tf in ("15m", "1h", "4h", "1d"):
            vol_bars, vol_tf = load_frvp_source_bars(
                runtime.market_pool,
                symbol,
                tf,
                min_open_ts=int(ohlcv.open_ts[0]),
                max_close_ts=bar_close_ts,
            )
        try:
            aged_entries = load_active_structural_zones(
                runtime.market_pool,
                symbol,
                tf,
                before_open_ts=int(ohlcv.open_ts[0]),
                max_confirmed_ts=bar_close_ts,
                max_updated_ts=bar_close_ts,
            )
            aged_zones = tuple(replace(z, confirmed_idx=-1) for z, *_ in aged_entries)
        except sqlite3.OperationalError as exc:
            if "no such table" not in str(exc).lower():
                LOGGER.warning("structural_zones lookup failed for %s %s: %s", symbol, tf, exc)
    return ChartRenderRequest(
        symbol=symbol,
        tf=tf,
        title=f"PT {topic}",
        ohlcv=ohlcv,
        market=market,
        force_orders=tuple(pairs),
        bar_open_ms=bar,
        plan_id=plan_id,
        entry_price=entry,
        sl_price=sl,
        tp_price=tp,
        tp1_price=tp1,
        tick_size=tick_size,
        volume_bars=vol_bars,
        volume_source_tf=vol_tf,
        aged_zones=aged_zones,
        layers=("reversal",)
        if market == "spot"
        else ("liquidity", "heatmap", "peak_dump", "disbalance"),
    )


def _expire_terminal_signal(
    runtime: DeliveryRuntime, tg: TelegramDispatcher, photo: str, ids: list[int],
) -> bool:
    try:
        parsed = loads(photo)
    except (ValueError, TypeError) as exc:
        LOGGER.warning("Expiring outbox %s with invalid photo JSON: %s", ids, exc)
        tg.mark_expired(ids)
        return True
    if not isinstance(parsed, dict):
        LOGGER.warning("Expiring outbox %s with non-dict photo payload", ids)
        tg.mark_expired(ids)
        return True
    plan_id = parsed.get("plan_id")
    if not plan_id:
        return False
    row = runtime.market_pool.fetchone(
        "SELECT status FROM signal_outcomes WHERE plan_id=?", (plan_id,),
    )
    if row is None:
        exists = runtime.market_pool.fetchone(
            "SELECT 1 FROM trade_plans WHERE plan_id=?", (plan_id,),
        )
        if exists is None:
            LOGGER.warning("Expiring outbox %s for deleted plan %s", ids, plan_id)
            tg.mark_expired(ids)
            return True
        return False
    if row["status"] in ("PENDING", "ACTIVE"):
        return False
    tg.mark_expired(ids)
    return True


async def _dispatch_lane(
    runtime: DeliveryRuntime,
    tg: TelegramDispatcher,
    session: aiohttp.ClientSession,
    stop_evt: asyncio.Event,
    renderer: AsyncChartRenderer | None,
) -> None:
    """Disjoint SQL priority ranges keep the P0 worker independent of slow PNG and HTTP."""
    emergency = renderer is None
    prefix = "p0_" if emergency else ""
    status = runtime.tg_worker_status
    last_mkt_dv = -1
    while not stop_evt.is_set():
        try:
            if emergency:
                await asyncio.to_thread(_drain_oms_p0_events, runtime, tg)
            else:
                mkt_dv = await asyncio.to_thread(runtime.market_pool.data_version)
                if mkt_dv != last_mkt_dv:
                    await asyncio.to_thread(_drain_market_alerts, runtime, tg)
                    last_mkt_dv = mkt_dv
            due = await asyncio.to_thread(
                tg.fetch_due_outbox,
                min_priority=PRIORITY_P0 if emergency else PRIORITY_P1,
                max_priority=PRIORITY_P0 if emergency else PRIORITY_P2,
            )
            by_id = {it.id: it for it in due}
            for ids, topic_str, _, prio in batch_p2_messages(due):
                if stop_evt.is_set() or tg.rate_limiter.wait_time_s(priority=prio) > 0:
                    break
                items = [by_id[i] for i in ids]
                topic = cast(TopicName, topic_str)
                photo = items[0].photo_path
                png = None
                if renderer is not None and photo and prio == PRIORITY_P1:
                    now_ms = int(time.time() * 1000)
                    if all(0 < it.expires_at_ms <= now_ms for it in items):
                        await asyncio.to_thread(tg.mark_expired, ids)
                        continue
                    if topic == "signals" and await asyncio.to_thread(
                        _expire_terminal_signal, runtime, tg, photo, ids,
                    ):
                        continue
                    try:
                        request = await asyncio.to_thread(
                            _load_chart_request, runtime, photo, topic
                        )
                        png = await renderer.render_png(request)
                        status["png_error"] = "" if png else "timeout"
                    except (
                        HTTPException,
                        sqlite3.Error,
                        AttributeError,
                        ValueError,
                        KeyError,
                        TypeError,
                        OSError,
                        RuntimeError,
                    ) as exc:
                        status["png_error"] = str(exc)
                        LOGGER.warning("Skipping chart for outbox id %d: %s", ids[0], exc)
                    if topic == "signals" and await asyncio.to_thread(
                        _expire_terminal_signal, runtime, tg, photo, ids,
                    ):
                        continue
                status[prefix + "last_outcome"] = await tg.dispatch_attempt(
                    session,
                    items=items,
                    topic=topic,
                    png_bytes=png,
                    retry_delay_s=5.0 if emergency else 10.0,
                )
            status[prefix + "last_loop_ms"] = int(time.time() * 1000)
            status[prefix + "last_error"] = ""
        except (aiohttp.ClientError, sqlite3.Error, OSError, ValueError, RuntimeError) as exc:
            status[prefix + "last_error"] = type(exc).__name__
            LOGGER.warning("Telegram %sloop error (%s)", prefix, type(exc).__name__)
        await asyncio.sleep(0.5 if emergency else 3.0)


async def _telegram_alert_loop(
    runtime: DeliveryRuntime,
    tg_cfg: TelegramConfig,
    stop_evt: asyncio.Event,
) -> None:
    tg = await asyncio.to_thread(TelegramDispatcher, runtime.delivery_writer, tg_cfg)
    renderer = AsyncChartRenderer()
    runtime.tg_worker_status.update(enabled=True, state="running")
    try:
        async with aiohttp.ClientSession() as session, asyncio.TaskGroup() as group:
            group.create_task(_dispatch_lane(runtime, tg, session, stop_evt, None))
            group.create_task(_dispatch_lane(runtime, tg, session, stop_evt, renderer))
    finally:
        runtime.tg_worker_status["state"] = "stopped"
        await asyncio.to_thread(renderer.close)


async def run_delivery_service(config: PlatformConfig) -> None:
    """Start Uvicorn serving pt-delivery FastAPI app + optional Telegram worker (1 DBWriter)."""
    runtime = await asyncio.to_thread(DeliveryRuntime, config)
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
        runtime.tg_worker_status["enabled"] = False
        runtime.tg_worker_status["state"] = "idle"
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
        await asyncio.to_thread(runtime.close)
