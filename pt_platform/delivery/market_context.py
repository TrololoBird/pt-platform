"""Live market context shared by signal explanations and the terminal."""

import time

from pt_platform.delivery.schemas import MarketContextDto
from pt_platform.storage.db import ReadOnlyPool

_VOLUME_FRESHNESS_MAX_AGE_MS = 600_000


def load_market_context(
    market_pool: ReadOnlyPool,
    symbol: str,
) -> MarketContextDto:
    """Load live market context with separate ticker/mark/OI clocks and strict SHORT freshness."""
    now_ms = int(time.time() * 1000)

    # Resolve futures symbol if a spot symbol like BTC/USDT or PEPE/USDT was passed
    if ":" in symbol:
        lookup_sym = symbol
    else:
        sp = market_pool.fetchone(
            "SELECT futures_symbol FROM spot_instruments "
            "WHERE symbol = ? AND is_active = 1 AND futures_symbol IS NOT NULL LIMIT 1;",
            (symbol,),
        )
        lookup_sym = str(sp["futures_symbol"]) if sp is not None else f"{symbol}:USDT"
    inst = market_pool.fetchone(
        """
        SELECT tradable_on_bingx, tradable_on_bingx_live,
               tradable_on_bingx_vst, price_precision, updated_at_ms
        FROM instruments WHERE symbol = ?;
        """,
        (lookup_sym,),
    )
    bingx = bool(inst["tradable_on_bingx"]) if inst is not None else False
    bingx_live = bool(inst["tradable_on_bingx_live"]) if inst is not None else False
    bingx_vst = bool(inst["tradable_on_bingx_vst"]) if inst is not None else False

    vol_24h = 0.0
    ts_ticker_ms = 0
    ts_mark_ms = 0
    ts_oi_ms = 0
    last_price: float | None = None
    pct_24h: float | None = None
    funding_rate: float | None = None
    next_funding_ts: int | None = None
    oi: float | None = None
    oi_usdt: float | None = None

    lq = market_pool.fetchone(
        """
        SELECT last_price, price_change_pct_24h, volume_24h_usdt, ts_ticker_ms,
               mark_price, index_price, funding_rate, next_funding_ts, ts_mark_ms,
               open_interest, open_interest_usdt, ts_oi_ms
        FROM latest_quotes
        WHERE symbol = ?;
        """,
        (lookup_sym,),
    )
    if lq is not None:
        ts_ticker_ms = int(lq["ts_ticker_ms"] or 0)
        ts_mark_ms = int(lq["ts_mark_ms"] or 0)
        ts_oi_ms = int(lq["ts_oi_ms"] or 0)
        if lq["last_price"] is not None:
            last_price = float(lq["last_price"])
        if lq["price_change_pct_24h"] is not None:
            pct_24h = float(lq["price_change_pct_24h"])
        if lq["volume_24h_usdt"] is not None and float(lq["volume_24h_usdt"]) > 0:
            vol_24h = float(lq["volume_24h_usdt"])
        if lq["funding_rate"] is not None:
            funding_rate = float(lq["funding_rate"])
        if lq["next_funding_ts"] is not None:
            next_funding_ts = int(lq["next_funding_ts"])
        if lq["open_interest"] is not None:
            oi = float(lq["open_interest"])
        if lq["open_interest_usdt"] is not None:
            oi_usdt = float(lq["open_interest_usdt"])
    oi_delta_pct: float | None = None
    oi_rows = market_pool.fetchall(
        """
        SELECT open_interest, open_interest_usdt, ts_ms FROM market_context
        WHERE symbol = ? AND open_interest IS NOT NULL AND open_interest > 0
        ORDER BY ts_ms DESC
        LIMIT 30;
        """,
        (lookup_sym,),
    )
    if oi is not None and len(oi_rows) >= 2:
        newest_oi = oi
        oldest_oi = float(oi_rows[-1]["open_interest"])
        if oldest_oi > 0:
            oi_delta_pct = round(((newest_oi - oldest_oi) / oldest_oi) * 100.0, 2)

    vol_age_ms = max(now_ms - ts_ticker_ms, 0) if ts_ticker_ms > 0 else 0
    volume_fresh = (
        0 < ts_ticker_ms <= now_ms + 1_000
        and vol_24h > 0.0 and vol_age_ms <= _VOLUME_FRESHNESS_MAX_AGE_MS
    )
    return MarketContextDto(
        symbol=symbol,
        last_price=last_price,
        last_price_ts_ms=ts_ticker_ms,
        price_change_pct_24h=pct_24h,
        volume_24h_usdt=vol_24h,
        volume_age_ms=vol_age_ms,
        volume_fresh=volume_fresh,
        ts_ticker_ms=ts_ticker_ms,
        ts_mark_ms=ts_mark_ms,
        ts_oi_ms=ts_oi_ms,
        open_interest=oi,
        open_interest_usdt=oi_usdt,
        oi_delta_pct=oi_delta_pct,
        funding_rate=funding_rate,
        next_funding_ts_ms=next_funding_ts,
        price_precision=int(inst["price_precision"]) if inst else 8,
        tradable_on_bingx=bingx,
        tradable_on_bingx_live=bingx_live,
        tradable_on_bingx_vst=bingx_vst,
    )
