"""DDL schemas for the three isolated SQLite WAL databases.

Single-writer ownership:
- market.db    -> pt-collector
- execution.db -> pt-executor
- delivery.db  -> pt-delivery
"""

from __future__ import annotations

MARKET_SCHEMA_SQL = """
PRAGMA user_version = 1;

CREATE TABLE IF NOT EXISTS instruments (
    symbol TEXT PRIMARY KEY,
    exchange_id TEXT NOT NULL,
    base TEXT NOT NULL,
    quote TEXT NOT NULL,
    tick_size REAL NOT NULL,
    step_size REAL NOT NULL,
    min_qty REAL NOT NULL,
    min_notional REAL NOT NULL,
    price_precision INTEGER NOT NULL,
    amount_precision INTEGER NOT NULL,
    volume_24h_usdt REAL NOT NULL DEFAULT 0.0,
    tradable_on_bingx INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_instruments_bingx_vol
    ON instruments (tradable_on_bingx, volume_24h_usdt DESC);

CREATE TABLE IF NOT EXISTS candles (
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    open_ts INTEGER NOT NULL,
    close_ts INTEGER NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL NOT NULL,
    quote_volume REAL NOT NULL,
    taker_buy_quote_volume REAL NOT NULL,
    trades_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (symbol, tf, open_ts)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_candles_tf_ts
    ON candles (tf, open_ts);

CREATE TABLE IF NOT EXISTS market_context (
    symbol TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    last_price REAL,
    mark_price REAL,
    index_price REAL,
    funding_rate REAL,
    next_funding_ts INTEGER,
    open_interest REAL,
    open_interest_usdt REAL,
    volume_24h_usdt REAL,
    price_change_pct_24h REAL,
    PRIMARY KEY (symbol, ts_ms)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_market_context_ts
    ON market_context (ts_ms DESC);

CREATE TABLE IF NOT EXISTS force_orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    side TEXT NOT NULL,
    price REAL NOT NULL,
    qty REAL NOT NULL,
    quote_qty REAL NOT NULL,
    order_status TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_force_orders_symbol_ts
    ON force_orders (symbol, ts_ms DESC);

CREATE TABLE IF NOT EXISTS collector_health (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    updated_at_ms INTEGER NOT NULL,
    symbols_total INTEGER NOT NULL,
    symbols_bingx INTEGER NOT NULL,
    ws_shards_connected INTEGER NOT NULL,
    ws_shards_total INTEGER NOT NULL,
    ws_reconnects INTEGER NOT NULL DEFAULT 0,
    candles_written INTEGER NOT NULL,
    force_orders_written INTEGER NOT NULL,
    oi_points_written INTEGER NOT NULL,
    cpu_pct REAL NOT NULL,
    loop_lag_p95_ms REAL NOT NULL,
    loop_lag_max_ms REAL NOT NULL DEFAULT 0.0,
    gc_pause_max_ms REAL NOT NULL DEFAULT 0.0,
    last_exchange_event_ms INTEGER NOT NULL DEFAULT 0,
    backfill_complete INTEGER NOT NULL,
    degraded INTEGER NOT NULL DEFAULT 0,
    wal_busy INTEGER NOT NULL DEFAULT 0,
    wal_log INTEGER NOT NULL DEFAULT 0,
    wal_checkpointed INTEGER NOT NULL DEFAULT 0,
    runtime_errors_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    module TEXT NOT NULL,
    severity TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    bar_ts INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alerts_created
    ON alerts (created_at_ms DESC);

CREATE TABLE IF NOT EXISTS trade_plans (
    plan_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    strategy TEXT NOT NULL,
    strategy_bar_ts INTEGER NOT NULL,
    direction TEXT NOT NULL,
    entry_mode TEXT NOT NULL,
    entry_price REAL NOT NULL,
    sl_price REAL NOT NULL,
    tp_price REAL NOT NULL,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    risk_scale REAL NOT NULL,
    reason TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trade_plans_created
    ON trade_plans (created_at_ms DESC);
"""

EXECUTION_SCHEMA_SQL = """
PRAGMA user_version = 2;

CREATE TABLE IF NOT EXISTS consumed_plans (
    plan_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    ts_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    client_order_id TEXT PRIMARY KEY,
    exchange_order_id TEXT,
    plan_id TEXT,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT 'EXTERNAL',
    role TEXT NOT NULL DEFAULT 'ENTRY',
    reduce_only INTEGER NOT NULL DEFAULT 0,
    position_side TEXT NOT NULL DEFAULT 'BOTH',
    status TEXT NOT NULL,
    price REAL,
    amount REAL NOT NULL,
    filled REAL NOT NULL DEFAULT 0.0,
    avg_price REAL,
    sl_price REAL,
    tp_price REAL,
    expires_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    raw_error TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_orders_symbol_status
    ON orders (symbol, status);

CREATE TABLE IF NOT EXISTS positions (
    symbol TEXT NOT NULL,
    position_side TEXT NOT NULL DEFAULT 'BOTH',
    side TEXT NOT NULL,
    amount REAL NOT NULL,
    entry_price REAL NOT NULL,
    mark_price REAL,
    unrealized_pnl REAL NOT NULL DEFAULT 0.0,
    leverage REAL NOT NULL DEFAULT 1.0,
    sl_price REAL,
    tp_price REAL,
    origin TEXT NOT NULL DEFAULT 'INTERNAL',
    opened_at_ms INTEGER NOT NULL DEFAULT 0,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (symbol, position_side)
);

CREATE TABLE IF NOT EXISTS fills (
    fill_id TEXT PRIMARY KEY,
    client_order_id TEXT,
    exchange_order_id TEXT,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    price REAL NOT NULL,
    amount REAL NOT NULL,
    fee REAL NOT NULL DEFAULT 0.0,
    fee_currency TEXT NOT NULL DEFAULT 'USDT',
    ts_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_fills_symbol_ts
    ON fills (symbol, ts_ms DESC);

CREATE TABLE IF NOT EXISTS fills_cursor (
    symbol TEXT PRIMARY KEY,
    last_ts_ms INTEGER NOT NULL,
    last_fill_id TEXT NOT NULL DEFAULT '',
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS trades_pnl (
    trade_id TEXT PRIMARY KEY,
    plan_id TEXT,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    entry_price REAL NOT NULL,
    exit_price REAL NOT NULL,
    amount REAL NOT NULL,
    gross_pnl REAL NOT NULL,
    fee_total REAL NOT NULL,
    net_pnl REAL NOT NULL,
    opened_at_ms INTEGER NOT NULL,
    closed_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trades_pnl_closed
    ON trades_pnl (closed_at_ms DESC);

CREATE TABLE IF NOT EXISTS executor_heartbeat (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    updated_at_ms INTEGER NOT NULL,
    mode TEXT NOT NULL,
    reconciled INTEGER NOT NULL,
    last_reconcile_ms INTEGER NOT NULL,
    ws_orders_ok INTEGER NOT NULL,
    ws_positions_ok INTEGER NOT NULL,
    position_mode_synced INTEGER NOT NULL,
    free_balance_usdt REAL NOT NULL,
    last_error TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS oms_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    severity TEXT NOT NULL,
    event_type TEXT NOT NULL,
    symbol TEXT NOT NULL DEFAULT '',
    message TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_oms_events_id
    ON oms_events (id ASC);
"""

DELIVERY_SCHEMA_SQL = """
PRAGMA user_version = 1;

CREATE TABLE IF NOT EXISTS tg_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key TEXT UNIQUE,
    topic TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 1,
    text TEXT NOT NULL,
    photo_path TEXT,
    status TEXT NOT NULL DEFAULT 'PENDING',
    tg_message_id INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_ms INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    sent_at_ms INTEGER
);

CREATE INDEX IF NOT EXISTS idx_tg_outbox_status_prio
    ON tg_outbox (status, priority, next_retry_ms);

CREATE TABLE IF NOT EXISTS tg_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ui_focus (
    slot TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
"""
