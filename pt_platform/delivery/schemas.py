"""Pydantic contracts for pt-delivery FastAPI endpoints."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, computed_field

API_BUILD = "canonical"


class InstrumentItem(BaseModel):
    symbol: str
    exchange_id: str
    base: str
    quote: str
    volume_24h_usdt: float
    tradable_on_bingx: bool
    tradable_on_bingx_live: bool = False
    has_spot_1d: bool = False
    price_precision: int
    last_price: float | None = None
    price_change_pct_24h: float | None = None


class CandleBar(BaseModel):
    time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    provisional: bool = False
    quote_volume: float
    taker_buy_quote_volume: float


class FormingBarDto(BaseModel):
    observed_ms: int = 0
    time: int
    open_ts_ms: int
    close_ts_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    provisional: bool = False


class CandlesResponse(BaseModel):
    server_now_ms: int = 0
    forming_bar: FormingBarDto | None = None
    symbol: str
    market: str = "futures"
    tf: str
    bar_open_ts: int = 0
    bar_close_ts: int = 0
    calc_window: int = 500
    bars: list[CandleBar]


class ProfileDiagnostic(BaseModel):
    bins_count: int
    is_bimodal: bool
    kde_shift_bins: int
    prominence: float


class OperationalFields(BaseModel):
    distance_atr: float | None = None
    atr_price: float | None = None
    age_bars: int = 0
    age_hours: float = 0.0
    is_weekend_structure: bool = False
    neon_zone_pos: str = "UNKNOWN"
    profile_diag: ProfileDiagnostic | None = None
    operational_tier: str = "MAP_ONLY"
    tier_reasons: list[str] = Field(default_factory=list)


class LiquidityZoneDto(OperationalFields):
    zone_id: str
    kind: str
    structure: str
    direction: str
    state: str
    start_time: int
    end_time: int
    confirmed_time: int
    swept_time: int | None = None
    top: float
    bottom: float
    poc: float
    touches: int
    val: float | None = None
    vah: float | None = None
    tf: str | None = None


class HeatmapBandDto(BaseModel):
    band_id: str
    side: str
    leverage: int
    tier: str
    state: str
    start_time: int
    end_time: int | None = None
    price: float
    price_low: float
    price_high: float
    intensity: float
    cascade_validated: bool


class DivergenceDto(BaseModel):
    symbol: str
    tf: str
    kind: str
    metric: str
    pivot1_time: int
    pivot2_time: int
    confirmed_time: int
    price1: float
    price2: float
    osc1: float
    osc2: float
    strength: float


class NeonPointDto(BaseModel):
    time: int
    mid: float
    upper_inner: float
    upper_outer: float
    lower_inner: float
    lower_outer: float


class NeonChannelDto(BaseModel):
    status: str
    points: list[NeonPointDto]


class DisbalancePointDto(BaseModel):
    time: int
    score: float
    signal: int


class DisbalanceDto(BaseModel):
    status: str
    points: list[DisbalancePointDto]


class PeakDumpEventDto(BaseModel):
    time: int
    side: str
    grade: str
    price: float
    z_dev: float
    rsi7: float
    v_spike: float
    wick_ratio: float


class PeakDumpDto(BaseModel):
    status: str
    threshold_star_high: float
    overheat_zone: float
    interest_zone: float
    threshold_star_low: float
    events: list[PeakDumpEventDto]


class ReversalPointDto(BaseModel):
    time: int
    macro_floor: float
    capitulation: float
    capitulation_ema: float
    touch: bool
    accumulation: bool


class ReversalDto(BaseModel):
    status: str
    points: list[ReversalPointDto]


class CourseDto(BaseModel):
    """Closed bars in seconds. Null samples indicate warmup or no confirmed RSI line."""

    time: list[int]
    ma200: list[float | None] | None = None
    ema200: list[float | None] | None = None
    bb_upper: list[float | None] | None = None
    bb_lower: list[float | None] | None = None
    rsi: list[float | None] | None = None
    rsi_trend: list[float | None] | None = None
    macd: list[float | None] | None = None
    signal: list[float | None] | None = None
    histogram: list[float | None] | None = None


class IndicatorsResponse(BaseModel):
    range_top: float | None = None
    range_bottom: float | None = None
    range_start_ts: int | None = None
    symbol: str
    market: str = "futures"
    tf: str
    bar_open_ts: int = 0
    bar_close_ts: int = 0
    calc_window: int = 500
    oi_available: bool = False
    oi_valid: bool = False
    liquidity_zones: list[LiquidityZoneDto]
    htf_liquidity_zones: list[LiquidityZoneDto] = []
    heatmap_bands: list[HeatmapBandDto]
    divergences: list[DivergenceDto]
    neon_channel: NeonChannelDto | None = None
    course: CourseDto | None = None
    disbalance: DisbalanceDto | None = None
    peak_dump: PeakDumpDto | None = None
    reversal: ReversalDto | None = None


class DivergencesScannerResponse(BaseModel):
    tf: str
    market: str = "futures"
    scanned_symbols: int
    total_symbols: int = 0
    closed_bar_ts: int = 0
    bar_open_ms: int = 0
    bar_close_ms: int = 0
    computed_at_ms: int = 0
    items: list[DivergenceDto]


class PeakDumpScannerItemDto(BaseModel):
    symbol: str
    tf: str
    side: str
    grade: str
    time: int
    price: float
    z_dev: float
    rsi7: float
    v_spike: float
    status: str


class PeakDumpScannerResponse(BaseModel):
    tf: str
    market: str = "futures"
    scanned_symbols: int
    total_symbols: int = 0
    closed_bar_ts: int = 0
    bar_open_ms: int = 0
    bar_close_ms: int = 0
    computed_at_ms: int = 0
    items: list[PeakDumpScannerItemDto]


class ReversalScannerItemDto(BaseModel):
    symbol: str
    futures_symbol: str | None = None
    close: float
    macro_floor: float
    drawdown_pct: float
    distance_atr: float = 0.0
    capitulation: float
    touch: bool
    accumulation: bool
    regime: str = "NEUTRAL"
    status: str


class ReversalScannerResponse(BaseModel):
    market: str = "spot"
    scanned_symbols: int
    total_symbols: int = 0
    closed_bar_ts: int = 0
    bar_open_ms: int = 0
    bar_close_ms: int = 0
    computed_at_ms: int = 0
    items: list[ReversalScannerItemDto]


class FocusRequest(BaseModel):
    symbol: str
    tf: str


class FocusState(BaseModel):
    symbol: str
    tf: str
    updated_at_ms: int


class TradeRowDto(BaseModel):
    trade_id: str
    symbol: str
    side: str
    entry_price: float
    exit_price: float
    amount: float
    net_pnl: float
    closed_at_ms: int
    opened_at_ms: int
    tf: str | None = None
    setup_type: str | None = None
    entry_origin: str | None = None
    target_source: str | None = None
    policy_version: str | None = None
    mfe_pct: float | None = None
    mae_pct: float | None = None
    excursion_samples: int = 0


class TradesSummaryResponse(BaseModel):
    execution_available: bool
    schema_version: int = 0
    executor_status: str = "OFFLINE"
    executor_mode: str = "UNKNOWN"
    last_reconcile_ms: int = 0
    heartbeat_updated_ms: int = 0
    total_trades: int
    winrate_pct: float
    profit_factor: float | None = None
    max_drawdown_usdt: float
    net_pnl_usdt: float
    trades: list[TradeRowDto]


class TargetZoneDto(BaseModel):
    tf: str
    source: str
    zone_id: str
    bottom: float
    top: float
    poc: float
    start_time: int
    confirmed_time: int
    reconstructed: bool = False


class LiveSignalDto(OperationalFields):
    distance_pct: float | None = None
    cancel_reason: str | None = None
    outcome_status: str | None = None
    outcome_r: float | None = None
    outcome_tp1_hit: bool = False
    same_bar_conflict: bool = False
    filled_bar_ts: int | None = None
    filled_at_ms: int | None = None
    resolved_at_ms: int | None = None
    resolved_price: float | None = None
    tp1_hit_at_ms: int | None = None
    target_zone: TargetZoneDto | None = None
    plan_id: str
    symbol: str
    tf: str
    strategy: str
    strategy_bar_ts: int = 0
    direction: str
    entry_mode: str
    entry_price: float
    sl_price: float
    tp_price: float
    stop_pct: float
    price_precision: int | None = None
    created_at_ms: int
    is_active: bool = True
    execution_status: str | None = None
    filled_amount: float = 0.0
    reason: str
    meta: dict[str, Any] = {}


class LiveSignalsResponse(BaseModel):
    total: int
    items: list[LiveSignalDto]


class BuildInfoDto(BaseModel):
    git_sha: str = ""
    git_dirty: bool | str = False
    started_at_ms: int = 0


class CollectorTelemetryDto(BaseModel):
    clock_skew_ms: int | None = None
    updated_at_ms: int = 0
    ws_shards_connected: int = 0
    ws_shards_total: int = 0
    ws_reconnects: int = 0
    cpu_pct: float = 0.0
    loop_lag_p95_ms: float = 0.0
    loop_lag_max_ms: float = 0.0
    gc_pause_max_ms: float = 0.0
    last_exchange_event_ms: int = 0
    backfill_complete: bool = False
    degraded: bool = False
    degraded_reasons: list[str] = Field(default_factory=list)
    worker_errors: int = 0
    dead_letter_count: int = 0
    pending_evaluations: int = 0
    wal_checkpoint: dict[str, int] = {}
    runtime_errors: dict[str, int] = {}
    spot_1d_ready: bool = False
    spot_symbols_total: int = 0
    tf_last_close_ms: dict[str, int] = {}
    eval_queue_depth: int = 0
    eval_queue_max: int = 0
    last_close_arrival_ms: int = 0
    last_close_write_ms: int = 0
    sqlite_write_ms: int = 0
    last_close_sqlite_write_ms: int = 0
    last_close_eval_p50_ms: int = 0
    last_close_eval_p95_ms: int = 0
    last_close_eval_max_ms: int = 0
    last_close_ts_ms: int = 0
    last_close_eval_count: int = 0
    tf_batch_state: dict[str, dict[str, int]] = {}
    orderbook_status: dict[str, Any] = {}
    build_info: BuildInfoDto = BuildInfoDto()


class ExecutorTelemetryDto(BaseModel):
    status: str = "OFFLINE"
    mode: str = "UNKNOWN"
    schema_version: int = 0
    entry_allowed: bool = False
    block_reason: str = ""
    auth_locked: bool = False
    reconciled: bool = False
    last_reconcile_ms: int = 0
    ws_orders_ok: bool = False
    ws_positions_ok: bool = False
    position_mode_synced: bool = False
    free_balance_usdt: float = 0.0
    balance_age_ms: int = 0
    updated_at_ms: int = 0
    last_error: str = ""


class HealthResponse(BaseModel):
    status: str
    api_build: str = API_BUILD
    build_info: BuildInfoDto = BuildInfoDto()
    market_symbols: int
    market_candles: int
    last_bar_age_ms: int = 0
    execution_available: bool
    ui_focus: FocusState | None
    db_modes: dict[str, str]
    wal_bytes: dict[str, int] = Field(default_factory=dict)
    collector: CollectorTelemetryDto = CollectorTelemetryDto()
    executor: ExecutorTelemetryDto = ExecutorTelemetryDto()
    telegram_pending: int = 0
    telegram_failed: int = 0
    telegram_worker: dict[str, Any] = {}
    monitoring_denylist_count: int = 0
    monitoring_denylist_age_days: int | None = None
    monitoring_denylist_stale: bool = False


class DecisionFactDto(BaseModel):
    module: str
    label: str
    detail: str
    tone: str = "neutral"


class StrategyDecisionDto(BaseModel):
    strategy: str
    label: str
    status: str
    direction: str | None = None
    reason_code: str
    reason_text: str
    detail: str = ""
    observed: dict[str, Any] = {}
    threshold: dict[str, Any] = {}
    best_candidate_zone_id: str | None = None
    nearest_obstacle_price: float | None = None
    nearest_obstacle_r: float | None = None
    setup_class: str | None = None
    entry_price: float | None = None
    sl_price: float | None = None
    tp_price: float | None = None
    net_rr: float | None = None
    zone_id: str | None = None
    trigger_type: str | None = None
    linked_plan_id: str | None = None


class MarketContextDto(BaseModel):
    price_precision: int = 8
    btc: dict[str, dict[str, Any]] = {}
    symbol: str
    last_price: float | None = None
    last_price_ts_ms: int = 0
    price_change_pct_24h: float | None = None
    volume_24h_usdt: float = 0.0
    volume_age_ms: int = 0
    volume_fresh: bool = False
    ts_ticker_ms: int = 0
    ts_mark_ms: int = 0
    ts_oi_ms: int = 0
    open_interest: float | None = None
    open_interest_usdt: float | None = None
    oi_delta_pct: float | None = None
    funding_rate: float | None = None
    next_funding_ts_ms: int | None = None
    tradable_on_bingx: bool = False
    tradable_on_bingx_live: bool = False


def archive_after_ms(bar_time: int, bar_close_time: int, grace_ms: int = 60_000) -> int:
    """UI times are inclusive seconds, exchange closes end on millisecond 999."""
    close_ms = (bar_close_time + 1) * 1000 - 1
    duration_ms = (bar_close_time - bar_time + 1) * 1000
    return close_ms + duration_ms + grace_ms


class DecisionTraceResponse(BaseModel):
    range_top: float | None = None
    range_bottom: float | None = None
    range_start_ts: int | None = None
    symbol: str
    market: str = "futures"
    tf: str
    mode: str = "latest"
    source: str = "collector"
    bar_time: int
    bar_close_time: int
    evaluated_at_ms: int = 0
    calc_window: int = 500
    verdict: str
    verdict_label: str
    plan_id: str | None = None
    plan_status: str | None = None
    facts: list[DecisionFactDto]
    strategies: list[StrategyDecisionDto]
    active_plan: LiveSignalDto | None = None

    @computed_field
    @property
    def target_zone(self) -> TargetZoneDto | None:
        return self.active_plan.target_zone if self.active_plan else None

    metrics: dict[str, Any] = {}
    market_context: MarketContextDto

    @computed_field
    @property
    def archive_after_ms(self) -> int:
        return archive_after_ms(self.bar_time, self.bar_close_time)


class SignalOutcomeDto(BaseModel):
    entry_mode: str
    resolution_tf: str | None
    liquidity_class: str
    plan_id: str
    symbol: str
    tf: str
    direction: str
    structure_type: str | None
    status: str
    entry_price: float
    sl_price: float
    tp1_price: float | None
    tp_price: float
    result_r: float
    oms_result_r: float | None = None
    oms_be_hit: bool = False
    mfe_r: float | None
    mae_r: float | None
    excursion_formula: str = "price_risk"
    filled_bar_ts: int | None = None
    filled_at_ms: int | None = None
    resolved_price: float | None = None
    tp1_hit_at_ms: int | None = None
    tp1_hit: bool
    same_bar_conflict: bool
    strategy_bar_ts: int
    created_at_ms: int
    resolved_at_ms: int | None


class SignalGroupDto(BaseModel):
    profit_factor_r: float | None
    key: str
    filled: int
    closed: int
    winrate_pct: float | None
    total_net_r: float
    avg_mfe_r: float | None
    oms_total_net_r: float = 0.0
    oms_profit_factor_r: float | None = None


class SignalSummaryDto(BaseModel):
    five_minute_count: int
    native_count: int
    total_signals: int
    pending_count: int
    cancelled_before_fill_count: int
    expired_no_fill_count: int
    incomplete_count: int = 0
    filled_count: int
    fill_rate_pct: float | None
    active_count: int
    closed_count: int
    tp_count: int
    sl_count: int
    expired_open_count: int
    same_bar_conflict_count: int
    tp1_hit_count: int
    tp1_rate_pct: float | None
    winrate_pct: float | None
    total_net_r: float
    avg_net_r: float | None
    profit_factor_r: float | None
    avg_mfe_r: float | None
    avg_mae_r: float | None
    excursion_count: int = 0
    fee_denom_excursion_count: int = 0
    oms_total_net_r: float = 0.0
    oms_avg_net_r: float | None = None
    oms_profit_factor_r: float | None = None
    oms_be_saved_count: int = 0
    oms_covered_count: int = 0


class SignalStatsResponse(BaseModel):
    by_liquidity: list[SignalGroupDto]
    by_stop: list[SignalGroupDto]
    top_winners: list[SignalGroupDto]
    top_losers: list[SignalGroupDto]
    summary: SignalSummaryDto
    by_tf: list[SignalGroupDto]
    by_direction: list[SignalGroupDto]
    by_structure: list[SignalGroupDto]
    by_tf_structure: list[SignalGroupDto] = Field(default_factory=list)
    by_target_source: list[SignalGroupDto] = Field(default_factory=list)
    by_exchange: list[SignalGroupDto] = Field(default_factory=list)
    by_bb_squeeze: list[SignalGroupDto] = Field(default_factory=list)
    by_htf_1d_bb_squeeze: list[SignalGroupDto] = Field(default_factory=list)
    items: list[SignalOutcomeDto]


class ExternalFeedDto(BaseModel):
    feed_key: str
    source: str
    fetched_at_ms: int
    payload: dict[str, Any] = Field(default_factory=dict)


class SpotPoolTrancheDto(BaseModel):
    pool: int
    weight: float
    allocation_usdt: float
    target_price: float
    level_source: str = ""


class SpotPoolPlanDto(BaseModel):
    symbol: str
    futures_symbol: str | None = None
    status: str
    last_close: float
    macro_floor: float
    drawdown_pct: float
    capitulation: float
    sl_price: float | None = None
    horizon: str
    margin_mode: str = "SPOT_ISOLATED_NO_UTA"
    avg_entry_price: float = 0.0
    avg_entry_all_filled: float = 0.0
    target_x2_price: float = 0.0
    target_x2_avg_price: float = 0.0
    take_profit_50pct_free_coins: bool = True
    pools: list[SpotPoolTrancheDto]
    cash_reserve_usdt: float
    cash_reserve_pct: float = 0.0


class SpotPlansResponse(BaseModel):
    capital_usdt: float
    pool_weights: tuple[float, float, float]
    items: list[SpotPoolPlanDto]
