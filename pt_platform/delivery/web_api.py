"""FastAPI web API for pt-delivery (strictly mode=ro on market.db and execution.db)."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Annotated, Any, Literal, TypeVar

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from pt_platform.config import PlatformConfig, monitoring_denylist_age_days
from pt_platform.core.types import COLLECTOR_TFS, TF_MS, MarketKind, Timeframe, is_timeframe
from pt_platform.delivery.decision_trace import (
    build_decision_trace,
    indicator_range,
    plan_row_to_dto,
)
from pt_platform.delivery.runtime import DeliveryRuntime, IndicatorBundle, update_forming_bar
from pt_platform.delivery.schemas import (
    API_BUILD,
    BuildInfoDto,
    CandleBar,
    CandlesResponse,
    CourseDto,
    DecisionTraceResponse,
    DisbalanceDto,
    DisbalancePointDto,
    DivergenceDto,
    DivergencesScannerResponse,
    ExternalFeedDto,
    FocusRequest,
    FocusState,
    FormingBarDto,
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
    SignalStatsResponse,
    SpotPlansResponse,
    TradesSummaryResponse,
)
from pt_platform.delivery.signal_stats import load_signal_stats
from pt_platform.indicators.common import FloatArr
from pt_platform.indicators.divergences import rsi_trendline
from pt_platform.indicators.profile_context import course_factors
from pt_platform.storage.market_store import CANONICAL_CALC_WINDOW

STATIC_DIR = Path(__file__).resolve().parent / "static"
LOGGER = logging.getLogger("pt_platform.delivery.web_api")
_T = TypeVar("_T")


@dataclass(slots=True)
class _LiveBars:
    """Per-subscription display state. REST latency must never delay plan notifications."""

    symbol: str
    tf: str
    market: MarketKind
    refresh: asyncio.Task[FormingBarDto | None] | None = None
    forming: FormingBarDto | None = None
    next_refresh: float = 0.0
    started_ms: int = 0
    last_tick: int = 0
    last_sent: tuple[Any, ...] | None = None

    async def close(self) -> None:
        if self.refresh is not None:
            self.refresh.cancel()
            await asyncio.gather(self.refresh, return_exceptions=True)

    def _start_refresh(self, rt: DeliveryRuntime) -> None:
        self.started_ms = int(time.time() * 1000)
        self.refresh = asyncio.create_task(rt.fetch_forming_bar(self.symbol, self.tf, self.market))
        self.next_refresh = time.monotonic() + (6 if self.market == "spot" else 3)

    async def poll(self, rt: DeliveryRuntime, *, changed: bool = True) -> dict[str, Any] | None:
        if not changed and (self.refresh is None or not self.refresh.done()):
            if self.refresh is None and time.monotonic() >= self.next_refresh:
                self._start_refresh(rt)
            return None
        if self.refresh is not None and self.refresh.done():
            fresh = self.refresh.result()
            self.refresh = None
            if fresh is not None:
                previous = self.forming
                if previous and previous.open_ts_ms == fresh.open_ts_ms and fresh.volume == 0:
                    # A timeout estimate must preserve observed extrema and traded volume.
                    fresh = fresh.model_copy(update={
                        "open": previous.open, "volume": previous.volume,
                        "high": max(previous.high, fresh.close),
                        "low": min(previous.low, fresh.close),
                    })
                self.forming = fresh
                # Reapply a tick received while the REST request was still in flight.
                self.last_tick = self.started_ms
        if self.refresh is None and time.monotonic() >= self.next_refresh:
            self._start_refresh(rt)

        snap = await asyncio.to_thread(
            rt.load_latest_bar_and_price, self.symbol, self.tf, market=self.market,
        )
        if snap is None:
            return None
        now = int(time.time() * 1000)
        cb = snap["closed_bar"]
        tick = snap["price_ts_ms"] or 0
        if self.forming and self.forming.open_ts_ms <= cb["close_ts_ms"]:
            self.forming = None
        self.forming = update_forming_bar(
            self.forming, snap["last_price"], tick if tick > self.last_tick else None, now,
        )
        if tick <= now + 1_000:
            self.last_tick = max(self.last_tick, tick)
        ctx = snap.get("context") or {}
        sig = (
            cb["time"],
            snap["last_price"],
            tick,
            self.forming,
            ctx.get("funding_rate"),
            ctx.get("open_interest"),
            ctx.get("oi_delta_pct"),
        )
        if sig == self.last_sent:
            return None
        self.last_sent = sig
        return {
            "symbol": self.symbol, "tf": self.tf, **snap, "server_now_ms": now,
            "forming_bar": self.forming.model_dump() if self.forming else None,
        }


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


def _course_layers(bundle: IndicatorBundle, enabled: set[str]) -> CourseDto | None:
    if not enabled.intersection({"ma200", "ema200", "bb", "rsi", "macd"}):
        return None

    def samples(values: FloatArr) -> list[float | None]:
        return [float(v) if isfinite(v) else None for v in values]

    bars = bundle.ohlcv
    data = CourseDto(time=(bars.open_ts // 1000).tolist())
    if enabled.intersection({"ma200", "ema200", "bb"}):
        factors = course_factors(bars.close)
        if "ma200" in enabled:
            data.ma200 = samples(factors.ma200)
        if "ema200" in enabled:
            data.ema200 = samples(factors.ema200)
        if "bb" in enabled:
            data.bb_upper = samples(factors.upper)
            data.bb_lower = samples(factors.lower)
    div = bundle.div
    if "rsi" in enabled:
        data.rsi = samples(div.rsi)
        data.rsi_trend = [
            point.line_value for point in rsi_trendline(div.rsi, bars.close, bundle.tf)
        ]
    if "macd" in enabled:
        data.macd = samples(div.macd)
        data.signal = samples(div.macd_signal)
        data.histogram = samples(div.macd - div.macd_signal)
    return data


def _compute_indicators_sync(
    rt: DeliveryRuntime,
    symbol: str,
    tf: str,
    limit: int,
    layers: str,
    market: MarketKind = "futures",
    max_distance_atr: float = 5.0,
) -> IndicatorsResponse:
    bundle = rt.get_or_compute_indicators(symbol, tf, market=market, limit=limit)
    ohlcv = bundle.ohlcv
    enabled = {item.strip().lower() for item in layers.split(",") if item.strip()}

    liq_dtos: list[LiquidityZoneDto] = []
    if "liquidity" in enabled:
        for z in bundle.liq.zones:
            if z.state not in ("ACTIVE","TRAP","DOUBLE_TRAP"):
                continue
            liq_dtos.append(
                LiquidityZoneDto(
                    zone_id=z.zone_id, kind=z.kind, structure=z.construct,
                    direction=z.direction, state=z.state,
                    start_time=z.start_ts // 1000, end_time=z.end_ts // 1000,
                    confirmed_time=z.confirmed_ts // 1000,
                    swept_time=z.swept_ts // 1000 if z.swept_ts is not None else None,
                    top=z.top, bottom=z.bottom, poc=z.poc, touches=z.touches, tf=bundle.tf,
                    val=z.val, vah=z.vah,
                )
            )

        if is_timeframe(bundle.tf):
            rt.operational.zones(symbol, bundle.tf, market == "spot", ohlcv, liq_dtos,
                                 bundle.liq.zones, max_distance_atr)

    htf_liq_dtos: list[LiquidityZoneDto] = []
    if market == "futures" and bundle.tf in ("1h", "4h") and "htf_1d" in enabled:
        try:
            htf_bundle = rt.get_or_compute_indicators(
                symbol, "1d", market="futures", limit=CANONICAL_CALC_WINDOW,
                as_of_open_ts=bundle.bar_close_ts + 1 - TF_MS["1d"],
            )
            tf_1d_ms = TF_MS["1d"]
            for z in htf_bundle.liq.zones:
                if z.state not in ("ACTIVE","TRAP","DOUBLE_TRAP"):
                    continue
                # Strictly causal: 1D zone is visible only once its confirmation 1D bar closed
                confirmed_close_ms = z.confirmed_ts + tf_1d_ms - 1
                if confirmed_close_ms <= bundle.bar_close_ts:
                    htf_liq_dtos.append(
                        LiquidityZoneDto(
                            zone_id=z.zone_id,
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
                            poc=z.poc, val=z.val, vah=z.vah,
                            touches=z.touches,
                            tf="1d",
                        )
                    )
            rt.operational.zones(symbol, "1d", False, htf_bundle.ohlcv, htf_liq_dtos,
                                 htf_bundle.liq.zones, max_distance_atr)
        except HTTPException:
            htf_liq_dtos = []

    hm_dtos: list[HeatmapBandDto] = []
    if "heatmap" in enabled and market != "spot":
        for b in bundle.hm.bands:
            if b.state == "SUPERSEDED":
                continue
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
                    score=round(float(dz.score[i]), 1),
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
        course=_course_layers(bundle, enabled),
        disbalance=disb_dto,
        peak_dump=pd_dto,
        reversal=rev_dto,
        **indicator_range(rt.market_pool, bundle),
    )


def create_app(
    config: PlatformConfig,
    *,
    runtime: DeliveryRuntime | None = None,
) -> FastAPI:
    """Create configured FastAPI application for pt-delivery."""
    state: dict[str, DeliveryRuntime] = {}
    last_denylist_warn: list[float] = [0.0]
    owns_runtime = runtime is None
    work_sem = asyncio.Semaphore(4)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        rt = runtime if runtime is not None else await asyncio.to_thread(DeliveryRuntime, config)
        state["rt"] = rt
        try:
            yield
        finally:
            await rt.close_http()
            if owns_runtime:
                await asyncio.to_thread(rt.close)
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
            denylist_age = monitoring_denylist_age_days(
                rt.cfg.execution.monitoring_denylist_updated_at
            )
            denylist_stale = denylist_age is None or denylist_age > 14
            if denylist_stale:
                now_mono = time.monotonic()
                if last_denylist_warn[0] <= 0.0 or now_mono - last_denylist_warn[0] >= 3600.0:
                    last_denylist_warn[0] = now_mono
                    age_label = "unknown" if denylist_age is None else f"{denylist_age} > 14"
                    LOGGER.warning(
                        "monitoring_denylist is stale (updated_at=%r age_days=%s)",
                        rt.cfg.execution.monitoring_denylist_updated_at,
                        age_label,
                    )
            return HealthResponse(
                status="ok",
                api_build=API_BUILD,
                build_info=BuildInfoDto(**rt.build_info),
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
                wal_bytes=rt.load_wal_sizes(),
                collector=rt.load_collector_telemetry(),
                executor=rt.load_executor_telemetry(),
                telegram_pending=tg_pending,
                telegram_failed=tg_failed,
                telegram_worker=rt.load_telegram_health(),
                monitoring_denylist_count=len(rt.cfg.execution.monitoring_denylist),
                monitoring_denylist_age_days=denylist_age,
                monitoring_denylist_stale=denylist_stale,
            )

        return await asyncio.to_thread(_build)

    @app.get("/api/instruments", response_model=list[InstrumentItem])
    async def get_instruments(
        q: str = "",
        bingx_only: bool = False,
        limit: Annotated[int, Query(ge=1, le=1000)] = 550,
    ) -> list[InstrumentItem]:
        return await _run_offloaded(
            lambda: _rt().load_instruments(
                q=q, bingx_only=bingx_only, limit=limit
            )
        )

    @app.get("/api/candles", response_model=CandlesResponse)
    async def get_candles(
        symbol: str,
        tf: str = "1h",
        market: str = "futures",
        limit: Annotated[int, Query(ge=10, le=1400)] = CANONICAL_CALC_WINDOW,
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
            tf_lit: Timeframe = eff_tf if is_timeframe(eff_tf) else "1h"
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

        response = await _run_offloaded(_load)
        response.forming_bar = await _rt().fetch_forming_bar(symbol, eff_tf, m_lit)
        response.server_now_ms = int(time.time() * 1000)
        return response

    @app.get("/api/indicators", response_model=IndicatorsResponse)
    async def get_indicators(
        symbol: str,
        tf: str = "1h",
        market: str = "futures",
        limit: Annotated[int, Query(ge=20, le=1000)] = CANONICAL_CALC_WINDOW,
        layers: str = (
            "liquidity,heatmap,divergences,neon,disbalance,peak_dump,reversal,"
            "ma200,ema200,bb,rsi,macd"
        ),
        max_distance_atr: Annotated[float, Query(gt=0, le=100)] = 5.0,
    ) -> IndicatorsResponse:
        m_lit = _validate_market(market)
        eff_tf = "1d" if m_lit == "spot" else _validate_tf(tf)
        return await _run_offloaded(
            lambda: _compute_indicators_sync(
                _rt(), symbol, eff_tf, limit, layers, market=m_lit,
                max_distance_atr=max_distance_atr,
            )
        )

    @app.get("/api/decision-trace", response_model=DecisionTraceResponse)
    async def get_decision_trace(
        symbol: str | None = None,
        tf: str = "1h",
        market: str = "futures",
        plan_id: str | None = None,
        bar_ts: int | None = None,
        max_distance_atr: Annotated[float, Query(gt=0, le=100)] = 5.0,
    ) -> DecisionTraceResponse:
        m_lit = _validate_market(market)
        if not plan_id:
            _validate_tf(tf)

        def _trace() -> DecisionTraceResponse:
            rt = _rt()
            trace = build_decision_trace(
                rt, symbol=symbol, market=m_lit, tf=tf, plan_id=plan_id, bar_ts=bar_ts,
            )
            if trace.active_plan:
                rt.operational.plan(trace.active_plan, max_distance_atr, int(time.time() * 1000))
            return trace

        return await _run_offloaded(_trace)

    @app.get("/api/divergences", response_model=DivergencesScannerResponse)
    async def get_divergences_scanner(
        tf: str = "1h",
        limit: Annotated[int, Query(ge=10, le=500)] = 200,
        bingx_only: bool = False,
    ) -> DivergencesScannerResponse:
        _validate_tf(tf)
        return await _run_offloaded(lambda: DivergencesScannerResponse(
            tf=tf, **_rt().scanner_page("divergences", tf, limit, bingx_only)
        ))

    @app.get("/api/scanners/peak-dump", response_model=PeakDumpScannerResponse)
    async def get_peak_dump_scanner(
        tf: str = "15m",
        limit: Annotated[int, Query(ge=10, le=500)] = 150,
        bingx_only: bool = False,
        side: Literal["PEAK", "DUMP"] | None = None,
        grade: Literal["DIAMOND", "GOLDEN", "SNIPER"] | None = None,
    ) -> PeakDumpScannerResponse:
        _validate_tf(tf)
        return await _run_offloaded(lambda: PeakDumpScannerResponse(
            tf=tf, **_rt().scanner_page("peak_dump", tf, limit, bingx_only, side, grade)
        ))

    @app.get("/api/scanners/reversal", response_model=ReversalScannerResponse)
    async def get_reversal_scanner(
        limit: Annotated[int, Query(ge=10, le=500)] = 150,
    ) -> ReversalScannerResponse:
        return await _run_offloaded(lambda: ReversalScannerResponse(
            **_rt().scanner_page("reversal", "1d", limit)
        ))

    @app.get("/api/signal-stats", response_model=SignalStatsResponse)
    async def signal_stats(
        period: Literal["24h", "7d", "all"] = "24h",
        tf: Literal["all", "15m", "30m", "1h", "4h", "1d"] = "all",
        bingx_only: bool = False,
        limit: Annotated[int, Query(ge=1, le=300)] = 100,
    ) -> SignalStatsResponse:
        days = {"24h": 1, "7d": 7, "all": 0}[period]
        since = int(time.time() * 1000) - days * 86_400_000 if days else 0
        return await _run_offloaded(lambda: load_signal_stats(
            _rt().market_pool, since_ms=since, tf=tf, bingx_only=bingx_only, limit=limit,
        ))

    @app.get("/api/signals", response_model=LiveSignalsResponse)
    async def get_live_signals(
        limit: Annotated[int, Query(ge=1, le=300)] = 100,
        nearest: bool = False,
        active_only: bool = False,
        max_distance_atr: Annotated[float, Query(gt=0, le=100)] = 5.0,
    ) -> LiveSignalsResponse:
        def _load() -> LiveSignalsResponse:
            rt = _rt()
            rows = rt.market_pool.fetchall(
                """
                SELECT p.*, i.price_precision, o.status AS outcome_status, o.result_r AS outcome_r,
                       o.tp1_hit AS outcome_tp1_hit, o.same_bar_conflict, o.cancel_reason,
                       q.last_price, o.filled_bar_ts, o.filled_at_ms, o.resolved_at_ms,
                       o.resolved_price, o.tp1_hit_at_ms
                FROM trade_plans p LEFT JOIN signal_outcomes o USING(plan_id)
                LEFT JOIN instruments i ON i.symbol=p.symbol
                LEFT JOIN latest_quotes q ON q.symbol=p.symbol
                WHERE NOT ? OR COALESCE(o.status, 'PENDING') IN ('PENDING', 'ACTIVE')
                ORDER BY CASE WHEN o.status='ACTIVE' THEN 0 ELSE 1 END,
                    CASE WHEN ? THEN abs(p.entry_price-q.last_price)
                    /nullif(q.last_price,0) END ASC NULLS LAST, p.created_at_ms DESC
                LIMIT ?;
                """,
                (active_only or nearest, nearest, limit),
            )
            plan_ids = [str(r["plan_id"]) for r in rows]
            exec_statuses = rt.get_plans_execution_statuses(plan_ids)
            now = int(time.time() * 1000)
            items: list[LiveSignalDto] = []
            for r in rows:
                pid = str(r["plan_id"])
                dto, _ = plan_row_to_dto(r, exec_statuses.get(pid))
                rt.operational.plan(dto, max_distance_atr, now)
                items.append(dto)
            return LiveSignalsResponse(total=len(items), items=items)

        return await _run_offloaded(_load)

    @app.get("/api/trades", response_model=TradesSummaryResponse)
    async def get_trades() -> TradesSummaryResponse:
        return await _run_offloaded(lambda: _rt().load_trades_summary())

    @app.get("/api/external-feeds", response_model=dict[str, ExternalFeedDto])
    async def get_external_feeds() -> dict[str, ExternalFeedDto]:
        return await _run_offloaded(lambda: _rt().load_external_feeds())

    @app.get("/api/spot-plans", response_model=SpotPlansResponse)
    async def get_spot_plans(
        capital_usdt: Annotated[float, Query(gt=0.0, le=100_000_000.0)] = 3_000.0,
        bingx_only: bool = False,
    ) -> SpotPlansResponse:
        return await _run_offloaded(
            lambda: _rt().load_spot_plans(capital_usdt=capital_usdt, bingx_only=bingx_only)
        )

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
        symbol: str = "BTC/USDT:USDT",
        tf: str = "1h",
        market: str = "futures",
    ) -> None:
        rt = _rt()
        cursor = await asyncio.to_thread(rt.latest_plan_cursor)
        await ws.accept()
        cur_sym = symbol
        cur_tf = tf if tf in COLLECTOR_TFS or tf == "1m" else "1h"
        cur_market: MarketKind = "spot" if market == "spot" else "futures"
        seq = 0
        init_tel = await asyncio.to_thread(rt.load_collector_telemetry)
        last_tf_closes: dict[str, int] = dict(init_tel.tf_last_close_ms)
        last_dv = -1
        bars = _LiveBars(cur_sym, "1d" if cur_market == "spot" else cur_tf, cur_market)
        try:
            while True:
                dv = await asyncio.to_thread(rt.market_pool.data_version)
                changed = dv != last_dv
                if changed:
                    plans = await asyncio.to_thread(rt.plans_after, cursor)
                    # Keep polling full pages even when the last write was a bulk insert.
                    last_dv = dv if len(plans) < 100 else -1
                    for plan in plans:
                        cursor = plan["plan_id"]
                        seq += 1
                        await ws.send_json({"seq": seq, "event": "plan_created", **dict(plan)})

                    # Emit explicit bar_closed events when collector finishes a TF batch
                    tel = await asyncio.to_thread(rt.load_collector_telemetry)
                    for tf_k, close_ts_v in tel.tf_last_close_ms.items():
                        prev_v = last_tf_closes.get(tf_k, 0)
                        if close_ts_v > prev_v:
                            last_tf_closes[tf_k] = close_ts_v
                            seq += 1
                            await ws.send_json(
                                {
                                    "seq": seq,
                                    "event": "bar_closed",
                                    "tf": tf_k,
                                    "bar_close_ts": close_ts_v,
                                }
                            )

                snap = await bars.poll(rt, changed=changed)
                if snap is not None:
                    seq += 1
                    await ws.send_json({"seq": seq, **snap})

                try:
                    msg = await asyncio.wait_for(ws.receive_json(), timeout=0.75)
                except TimeoutError:
                    continue
                if not isinstance(msg, dict):
                    continue
                previous = (cur_sym, cur_tf, cur_market)
                if isinstance(msg.get("symbol"), str) and msg["symbol"]:
                    cur_sym = msg["symbol"]
                if msg.get("tf") in (*COLLECTOR_TFS, "1m"):
                    cur_tf = msg["tf"]
                if msg.get("market") in ("futures", "spot"):
                    cur_market = msg["market"]
                if previous != (cur_sym, cur_tf, cur_market):
                    await bars.close()
                    last_dv = -1
                    bars = _LiveBars(
                        cur_sym, "1d" if cur_market == "spot" else cur_tf, cur_market,
                    )
        except WebSocketDisconnect:
            return
        except Exception:
            logging.getLogger(__name__).exception("Live stream failed")
            raise
        finally:
            await bars.close()

    return app
