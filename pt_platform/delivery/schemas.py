"""Pydantic contracts for pt-delivery FastAPI endpoints."""

from __future__ import annotations

from pydantic import BaseModel


class InstrumentItem(BaseModel):
    symbol: str
    exchange_id: str
    base: str
    quote: str
    volume_24h_usdt: float
    tradable_on_bingx: bool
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
    quote_volume: float
    taker_buy_quote_volume: float


class CandlesResponse(BaseModel):
    symbol: str
    tf: str
    bars: list[CandleBar]


class LiquidityZoneDto(BaseModel):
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


class IndicatorsResponse(BaseModel):
    symbol: str
    tf: str
    oi_available: bool = False
    liquidity_zones: list[LiquidityZoneDto]
    heatmap_bands: list[HeatmapBandDto]
    divergences: list[DivergenceDto]
    neon_channel: NeonChannelDto | None = None
    disbalance: DisbalanceDto | None = None
    peak_dump: PeakDumpDto | None = None
    reversal: ReversalDto | None = None


class DivergencesScannerResponse(BaseModel):
    tf: str
    scanned_symbols: int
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
    scanned_symbols: int
    items: list[PeakDumpScannerItemDto]


class ReversalScannerItemDto(BaseModel):
    symbol: str
    close: float
    macro_floor: float
    drawdown_pct: float
    capitulation: float
    touch: bool
    accumulation: bool
    status: str


class ReversalScannerResponse(BaseModel):
    scanned_symbols: int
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


class TradesSummaryResponse(BaseModel):
    execution_available: bool
    total_trades: int
    winrate_pct: float
    profit_factor: float
    max_drawdown_usdt: float
    net_pnl_usdt: float
    trades: list[TradeRowDto]


class LiveSignalDto(BaseModel):
    plan_id: str
    symbol: str
    tf: str
    strategy: str
    direction: str
    entry_mode: str
    entry_price: float
    sl_price: float
    tp_price: float
    stop_pct: float
    created_at_ms: int
    expires_at_ms: int = 0
    is_active: bool = True
    reason: str


class LiveSignalsResponse(BaseModel):
    total: int
    items: list[LiveSignalDto]


class HealthResponse(BaseModel):
    status: str
    market_symbols: int
    market_candles: int
    execution_available: bool
    ui_focus: FocusState | None
    db_modes: dict[str, str]
