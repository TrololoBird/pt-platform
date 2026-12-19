"""FastAPI web API for pt-delivery (strictly mode=ro on market.db and execution.db)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, TypeVar

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from pt_platform.config import PlatformConfig
from pt_platform.core.json_codec import loads
from pt_platform.core.types import COLLECTOR_TFS, TF_MS, MarketKind, Timeframe
from pt_platform.delivery.decision_trace import build_decision_trace
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.schemas import (
    API_BUILD,
    CandleBar,
    CandlesResponse,
    DecisionTraceResponse,
    DisbalanceDto,
    DisbalancePointDto,
    DivergenceDto,
    DivergencesScannerResponse,
    FocusRequest,
    FocusState,
    HealthResponse,
    HeatmapBandDto,
    IndicatorsResponse,
    InstrumentItem,
    LiquidityZoneDto,
    LiveSignalDto,
    LiveSignalsResponse,
    NeonChannelDto,
    NeonPointDto,
    PeakDumpDto,
    PeakDumpEventDto,
    PeakDumpScannerResponse,
    ReversalDto,
    ReversalPointDto,
    ReversalScannerResponse,
    TradesSummaryResponse,
)
from pt_platform.storage.market_store import CANONICAL_CALC_WINDOW

STATIC_DIR = Path(__file__).resolve().parent / "static"
_T = TypeVar("_T")


def _validate_tf(tf: str) -> str:
    if tf not in COLLECTOR_TFS and tf != "1m":
        raise HTTPException(status_code=400, detail=f"Unsupported timeframe: {tf}")
    return tf


def _validate_market(market: str) -> MarketKind:
    m = market.strip().lower()
    if m == "spot":
        return "spot"
    if m == "futures":
        return "futures"
    raise HTTPException(status_code=400, detail=f"Unsupported market: {market}")


def _compute_indicators_sync(
    rt: DeliveryRuntime,
    symbol: str,
    tf: str,
    limit: int,
    layers: str,
    market: MarketKind = "futures",
) -> IndicatorsResponse:
    bundle = rt.get_or_compute_indicators(symbol, tf, market=market, limit=limit)
    ohlcv = bundle.ohlcv
    enabled = {item.strip().lower() for item in layers.split(",") if item.strip()}

    liq_dtos: list[LiquidityZoneDto] = []
    if "liquidity" in enabled:
        for z in bundle.liq.zones:
            liq_dtos.append(
                LiquidityZoneDto(
                    zone_id=z.zone_id, kind=z.kind, structure=z.construct,
                    direction=z.direction, state=z.state,
                    start_time=z.start_ts // 1000, end_time=z.end_ts // 1000,
                    confirmed_time=z.confirmed_ts // 1000,
                    swept_time=z.swept_ts // 1000 if z.swept_ts is not None else None,
                    top=z.top, bottom=z.bottom, poc=z.poc, touches=z.touches, tf=bundle.tf,
                )
            )

    htf_liq_dtos: list[LiquidityZoneDto] = []
    if market == "futures" and bundle.tf in ("1h", "4h") and "htf_1d" in enabled:
        try:
            htf_bundle = rt.get_or_compute_indicators(
                symbol, "1d", market="futures", limit=CANONICAL_CALC_WINDOW
            )
            tf_1d_ms = TF_MS["1d"]
            for z in htf_bundle.liq.zones:
                # Strictly causal: 1D zone is visible only once its confirmation 1D bar closed
                confirmed_close_ms = z.confirmed_ts + tf_1d_ms - 1
                if confirmed_close_ms <= bundle.bar_close_ts:
                    htf_liq_dtos.append(
                        LiquidityZoneDto(
                            zone_id=f"1d:{z.zone_id}",
                            kind=z.kind,
                            structure=z.construct,
                            direction=z.direction,
                            state=z.state,
                            start_time=z.start_ts // 1000,
                            end_time=z.end_ts // 1000,
                            confirmed_time=confirmed_close_ms // 1000,
                            swept_time=z.swept_ts // 1000 if z.swept_ts is not None else None,
                            top=z.top,
                            bottom=z.bottom,
                            poc=z.poc,
                            touches=z.touches,
                            tf="1d",
                        )
                    )
        except HTTPException:
            htf_liq_dtos = []

    hm_dtos: list[HeatmapBandDto] = []
    if "heatmap" in enabled and market != "spot":
        for b in bundle.hm.bands:
            hm_dtos.append(
                HeatmapBandDto(
                    band_id=b.band_id, side=b.side, leverage=b.leverage, tier=b.tier,
                    state=b.state, start_time=b.start_ts // 1000,
                    end_time=b.swept_ts // 1000 if b.swept_ts is not None else None,
                    price=b.price, price_low=b.price_low, price_high=b.price_high,
                    intensity=round(b.decayed_intensity, 3),
                    cascade_validated=b.cascade_validated,
                )
            )

    div_dtos: list[DivergenceDto] = []
    if "divergences" in enabled:
        for sig in bundle.div.signals:
            div_dtos.append(
                DivergenceDto(
                    symbol=bundle.symbol, tf=bundle.tf, kind=sig.kind, metric=sig.metric,
                    pivot1_time=sig.pivot1_ts // 1000, pivot2_time=sig.pivot2_ts // 1000,
                    confirmed_time=sig.confirmed_ts // 1000,
                    price1=sig.price1, price2=sig.price2,
                    osc1=round(sig.osc1, 4), osc2=round(sig.osc2, 4),
                    strength=sig.strength,
                )
            )

    neon_dto: NeonChannelDto | None = None
    if "neon" in enabled:
        nc = bundle.neon
        neon_dto = NeonChannelDto(
            status=nc.status,
            points=[
                NeonPointDto(
                    time=int(ohlcv.open_ts[i]) // 1000, mid=float(nc.mid[i]),
                    upper_inner=float(nc.upper_inner[i]), upper_outer=float(nc.upper_outer[i]),
                    lower_inner=float(nc.lower_inner[i]), lower_outer=float(nc.lower_outer[i]),
                )
                for i in range(len(ohlcv))
            ],
        )

    disb_dto: DisbalanceDto | None = None
    if "disbalance" in enabled:
        dz = bundle.disb
        disb_dto = DisbalanceDto(
            status=dz.status,
            points=[
                DisbalancePointDto(
                    time=int(ohlcv.open_ts[i]) // 1000,
                    score=round(float(dz.score[i]), 2),
                    signal=int(dz.signal[i]),
                )
                for i in range(len(ohlcv))
            ],
        )

    pd_dto: PeakDumpDto | None = None
    if "peak_dump" in enabled:
        pd_res = bundle.pd_res
        pd_dto = PeakDumpDto(
            status=pd_res.status,
            threshold_star_high=round(pd_res.threshold_star_high, 8),
            overheat_zone=round(pd_res.overheat_zone, 8),
            interest_zone=round(pd_res.interest_zone, 8),
            threshold_star_low=round(pd_res.threshold_star_low, 8),
            events=[
                PeakDumpEventDto(
                    time=ev.open_ts // 1000, side=ev.side, grade=ev.grade,
                    price=ev.price, z_dev=ev.z_dev, rsi7=ev.rsi7,
                    v_spike=ev.v_spike, wick_ratio=ev.wick_ratio,
                )
                for ev in pd_res.events
            ],
        )

    rev_dto: ReversalDto | None = None
    if "reversal" in enabled and market == "spot" and bundle.rev is not None:
        rv = bundle.rev
        rev_dto = ReversalDto(
            status=rv.status,
            points=[
                ReversalPointDto(
                    time=int(ohlcv.open_ts[i]) // 1000,
                    macro_floor=float(rv.macro_floor[i]),
                    capitulation=round(float(rv.capitulation_index[i]), 2),
                    capitulation_ema=round(float(rv.capitulation_ema[i]), 2),
                    touch=bool(rv.touch_signal[i]),
                    accumulation=bool(rv.accumulation_bar[i]),
                )
                for i in range(len(ohlcv))
            ],
        )

    return IndicatorsResponse(
        symbol=bundle.symbol,
        market=bundle.market,
        tf=bundle.tf,
        bar_open_ts=bundle.bar_open_ts,
        bar_close_ts=bundle.bar_close_ts,
        calc_window=bundle.calc_window,
        oi_available=bundle.oi_available,
        oi_valid=bundle.oi_available,
        liquidity_zones=liq_dtos,
        htf_liquidity_zones=htf_liq_dtos,
        heatmap_bands=hm_dtos,
        divergences=div_dtos,
        neon_channel=neon_dto,
        disbalance=disb_dto,
        peak_dump=pd_dto,
        reversal=rev_dto,
    )


def create_app(
    config: PlatformConfig,
    *,
    runtime: DeliveryRuntime | None = None,
) -> FastAPI:
    """Create configured FastAPI application for pt-delivery."""
    state: dict[str, DeliveryRuntime] = {}
    owns_runtime = runtime is None
    work_sem = asyncio.Semaphore(4)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        rt = runtime if runtime is not None else DeliveryRuntime(config)
        state["rt"] = rt
        try:
            yield
        finally:
            if owns_runtime:
                rt.close()
            state.clear()

    app = FastAPI(title="Prizrak Trade Platform", version="0.2.0", lifespan=lifespan)
    if STATIC_DIR.is_dir():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    def _rt() -> DeliveryRuntime:
        return state["rt"]

    async def _run_offloaded(fn: Callable[[], _T]) -> _T:
        async with work_sem:
            return await asyncio.to_thread(fn)

    @app.get("/")
    async def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/api/health", response_model=HealthResponse)
    async def health() -> HealthResponse:
        # Decoupled from work_sem so heavy scanners NEVER block /api/health (<30ms target)
        def _build() -> HealthResponse:
            rt = _rt()
            syms_cnt, cans_cnt = rt.load_market_counts()
            tg_pending, tg_failed = rt.load_telegram_queue_counts()
            focus_row = rt.delivery_writer.fetchone(
                "SELECT symbol, tf, updated_at_ms FROM ui_focus WHERE slot = 'primary';"
            )
            focus = (
                FocusState(
                    symbol=str(focus_row["symbol"]),
                    tf=str(focus_row["tf"]),
                    updated_at_ms=int(focus_row["updated_at_ms"]),
                )
                if focus_row is not None
                else None
            )
            return HealthResponse(
                status="ok",
                api_build=API_BUILD,
                market_symbols=syms_cnt,
                market_candles=cans_cnt,
                last_bar_age_ms=rt.load_last_bar_age_ms(),
                execution_available=rt.execution_pool is not None,
                ui_focus=focus,
                db_modes={
                    "market": "ro",
                    "execution": "ro" if rt.execution_pool is not None else "absent",
                    "delivery": "rw",
                },
                collector=rt.load_collector_telemetry(),
                executor=rt.load_executor_telemetry(),
                telegram_pending=tg_pending,
                telegram_failed=tg_failed,
            )

        return await asyncio.to_thread(_build)

    @app.get("/api/instruments", response_model=list[InstrumentItem])
    async def get_instruments(
        q: str = Query(default=""),
        bingx_only: bool = Query(default=False),
        vst_only: bool = Query(default=False),
        limit: int = Query(default=550, ge=1, le=1000),
    ) -> list[InstrumentItem]:
        return await _run_offloaded(
            lambda: _rt().load_instruments(
                q=q, bingx_only=bingx_only, vst_only=vst_only, limit=limit
            )
        )

    @app.get("/api/candles", response_model=CandlesResponse)
    async def get_candles(
        symbol: str = Query(...),
        tf: str = Query(default="1h"),
        market: str = Query(default="futures"),
        limit: int = Query(default=CANONICAL_CALC_WINDOW, ge=10, le=1000),
    ) -> CandlesResponse:
        m_lit = _validate_market(market)
        eff_tf = "1d" if m_lit == "spot" else _validate_tf(tf)

        def _load() -> CandlesResponse:
            ohlcv = _rt().load_candles_only(symbol, eff_tf, limit, market=m_lit)
            bars = [
                CandleBar(
                    time=int(ohlcv.open_ts[i]) // 1000,
                    open=float(ohlcv.open[i]),
                    high=float(ohlcv.high[i]),
                    low=float(ohlcv.low[i]),
                    close=float(ohlcv.close[i]),
                    volume=float(ohlcv.volume[i]),
                    quote_volume=float(ohlcv.quote_volume[i]),
                    taker_buy_quote_volume=float(ohlcv.taker_buy_quote_volume[i]),
                )
                for i in range(len(ohlcv))
            ]
            last_idx = len(ohlcv) - 1
            b_open = int(ohlcv.open_ts[last_idx]) if last_idx >= 0 else 0
            tf_lit: Timeframe = eff_tf if eff_tf in TF_MS else "1h"  # type: ignore[assignment]
            b_close = (
                int(ohlcv.close_ts[last_idx])
                if (last_idx >= 0 and ohlcv.close_ts is not None)
                else (b_open + TF_MS[tf_lit] - 1 if b_open > 0 else 0)
            )
            return CandlesResponse(
                symbol=symbol,
                market=m_lit,
                tf=eff_tf,
                bar_open_ts=b_open,
                bar_close_ts=b_close,
                calc_window=limit,
                bars=bars,
            )

        return await _run_offloaded(_load)

    @app.get("/api/indicators", response_model=IndicatorsResponse)
    async def get_indicators(
        symbol: str = Query(...),
        tf: str = Query(default="1h"),
        market: str = Query(default="futures"),
        limit: int = Query(default=CANONICAL_CALC_WINDOW, ge=20, le=1000),
        layers: str = Query(
            default="liquidity,heatmap,divergences,neon,disbalance,peak_dump,reversal"
        ),
    ) -> IndicatorsResponse:
        m_lit = _validate_market(market)
        eff_tf = "1d" if m_lit == "spot" else _validate_tf(tf)
        return await _run_offloaded(
            lambda: _compute_indicators_sync(_rt(), symbol, eff_tf, limit, layers, market=m_lit)
        )

    @app.get("/api/decision-trace", response_model=DecisionTraceResponse)
    async def get_decision_trace(
        symbol: str | None = Query(default=None),
        tf: str = Query(default="1h"),
        market: str = Query(default="futures"),
        plan_id: str | None = Query(default=None),
        bar_ts: int | None = Query(default=None),
    ) -> DecisionTraceResponse:
        m_lit = _validate_market(market)
        if not plan_id:
            _validate_tf(tf)
        return await _run_offloaded(
            lambda: build_decision_trace(
                _rt(),
                symbol=symbol,
                market=m_lit,
                tf=tf,
                plan_id=plan_id,
                bar_ts=bar_ts,
            )
        )

    @app.get("/api/divergences", response_model=DivergencesScannerResponse)
    async def get_divergences_scanner(
        tf: str = Query(default="1h"),
        limit: int = Query(default=120, ge=10, le=450),
    ) -> DivergencesScannerResponse:
        _validate_tf(tf)
        return await _run_offloaded(lambda: _rt().scan_divergences(tf, limit))

    @app.get("/api/scanners/peak-dump", response_model=PeakDumpScannerResponse)
    async def get_peak_dump_scanner(
        tf: str = Query(default="15m"),
        limit: int = Query(default=120, ge=10, le=450),
    ) -> PeakDumpScannerResponse:
        _validate_tf(tf)
        return await _run_offloaded(lambda: _rt().scan_peak_dump(tf, limit))

    @app.get("/api/scanners/reversal", response_model=ReversalScannerResponse)
    async def get_reversal_scanner(
        limit: int = Query(default=120, ge=10, le=450),
    ) -> ReversalScannerResponse:
        return await _run_offloaded(lambda: _rt().scan_reversal_zones(limit))

    @app.get("/api/signals", response_model=LiveSignalsResponse)
    async def get_live_signals(
        limit: int = Query(default=100, ge=1, le=300),
    ) -> LiveSignalsResponse:
        def _load() -> LiveSignalsResponse:
            rt = _rt()
            now_ms = int(time.time() * 1000)
            rows = rt.market_pool.fetchall(
                """
                SELECT plan_id, symbol, tf, strategy, strategy_bar_ts, direction, entry_mode,
                       entry_price, sl_price, tp_price, created_at_ms, expires_at_ms,
                       reason, meta_json
                FROM trade_plans
                ORDER BY created_at_ms DESC
                LIMIT ?;
                """,
                (limit,),
            )
            items: list[LiveSignalDto] = []
            for r in rows:
                pid = str(r["plan_id"])
                meta_d: dict[str, object] = {}
                try:
                    raw_m = loads(str(r["meta_json"] or "{}"))
                    if isinstance(raw_m, dict):
                        meta_d = raw_m
                except Exception:
                    meta_d = {}
                exec_st = rt.get_plan_execution_status(pid)
                items.append(
                    LiveSignalDto(
                        plan_id=pid,
                        symbol=str(r["symbol"]),
                        tf=str(r["tf"]),
                        strategy=str(r["strategy"]),
                        strategy_bar_ts=int(r["strategy_bar_ts"]),
                        direction=str(r["direction"]),
                        entry_mode=str(r["entry_mode"]),
                        entry_price=float(r["entry_price"]),
                        sl_price=float(r["sl_price"]),
                        tp_price=float(r["tp_price"]),
                        stop_pct=round(
                            abs(float(r["entry_price"]) - float(r["sl_price"]))
                            / max(float(r["entry_price"]), 1e-12) * 100.0, 2,
                        ),
                        created_at_ms=int(r["created_at_ms"]),
                        expires_at_ms=int(r["expires_at_ms"]),
                        is_active=(exec_st is None and int(r["expires_at_ms"]) > now_ms),
                        execution_status=exec_st,
                        reason=str(r["reason"]),
                        meta=meta_d,
                    )
                )
            return LiveSignalsResponse(total=len(items), items=items)

        return await _run_offloaded(_load)

    @app.get("/api/trades", response_model=TradesSummaryResponse)
    async def get_trades() -> TradesSummaryResponse:
        return await _run_offloaded(lambda: _rt().load_trades_summary())

    @app.post("/api/focus", response_model=FocusState)
    async def set_focus(req: FocusRequest) -> FocusState:
        _validate_tf(req.tf)

        def _save() -> FocusState:
            rt = _rt()
            now_ms = int(time.time() * 1000)
            with rt.delivery_writer.transaction() as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO ui_focus (slot, symbol, tf, updated_at_ms) "
                    "VALUES ('primary', ?, ?, ?);",
                    (req.symbol, req.tf, now_ms),
                )
            return FocusState(symbol=req.symbol, tf=req.tf, updated_at_ms=now_ms)

        return await _run_offloaded(_save)

    @app.websocket("/ws/live")
    async def ws_live(
        ws: WebSocket,
        symbol: str = Query(default="BTC/USDT:USDT"),
        tf: str = Query(default="1h"),
        market: str = Query(default="futures"),
    ) -> None:
        await ws.accept()
        cur_sym = symbol
        cur_tf = tf if tf in COLLECTOR_TFS or tf == "1m" else "1h"
        cur_market: MarketKind = "spot" if market == "spot" else "futures"
        seq = 0
        last_sent_sig: tuple[int, float | None, int | None] | None = None
        last_tf_closes: dict[str, int] = {}
        try:
            while True:
                try:
                    msg = await asyncio.wait_for(ws.receive_json(), timeout=1.5)
                    if isinstance(msg, dict):
                        if isinstance(msg.get("symbol"), str) and msg["symbol"]:
                            cur_sym = msg["symbol"]
                            last_sent_sig = None
                        if isinstance(msg.get("tf"), str) and (
                            msg["tf"] in COLLECTOR_TFS or msg["tf"] == "1m"
                        ):
                            cur_tf = msg["tf"]
                            last_sent_sig = None
                        if msg.get("market") in ("futures", "spot"):
                            cur_market = msg["market"]
                            last_sent_sig = None
                except TimeoutError:
                    pass
                def _load_ws_snap(
                    s: str = cur_sym, t: str = cur_tf, m: MarketKind = cur_market
                ) -> dict[str, Any] | None:
                    return _rt().load_latest_bar_and_price(s, t, market=m)

                snap = await asyncio.to_thread(_load_ws_snap)
                if snap is not None:
                    cb = snap["closed_bar"]
                    sig = (int(cb["time"]), snap["last_price"], snap["price_ts_ms"])
                    if sig != last_sent_sig:
                        seq += 1
                        last_sent_sig = sig
                        await ws.send_json({"seq": seq, "symbol": cur_sym, "tf": cur_tf, **snap})

                # Emit explicit bar_closed events when collector finishes a TF batch
                tel = await asyncio.to_thread(lambda: _rt().load_collector_telemetry())
                for tf_k, close_ts_v in tel.tf_last_close_ms.items():
                    prev_v = last_tf_closes.get(tf_k, 0)
                    if close_ts_v > prev_v:
                        last_tf_closes[tf_k] = close_ts_v
                        if prev_v > 0:
                            seq += 1
                            await ws.send_json(
                                {
                                    "seq": seq,
                                    "event": "bar_closed",
                                    "tf": tf_k,
                                    "bar_close_ts": close_ts_v,
                                }
                            )
        except WebSocketDisconnect:
            return
        except Exception:
            return

    return app
