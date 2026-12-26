"""DDL schemas and idempotent migrations for the three isolated SQLite WAL databases.

Single-writer ownership:
- market.db    -> pt-collector
- execution.db -> pt-executor
- delivery.db  -> pt-delivery
"""

from __future__ import annotations

import sqlite3

from pt_platform.storage.outcome_context import backfill_excursions, backfill_outcomes
from pt_platform.storage.trade_journal import JOURNAL_SCHEMA_SQL

MARKET_SCHEMA_SQL = """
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
    tradable_on_bingx_live INTEGER NOT NULL DEFAULT 0,
    bingx_checked_ms INTEGER NOT NULL DEFAULT 0,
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

CREATE TABLE IF NOT EXISTS pending_evaluations (
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    open_ts INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (symbol, tf, open_ts)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS eval_dead_letters (
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    open_ts INTEGER NOT NULL,
    attempts INTEGER NOT NULL,
    error_type TEXT NOT NULL,
    error_message TEXT NOT NULL,
    failed_at_ms INTEGER NOT NULL,
    PRIMARY KEY (symbol, tf, open_ts)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS scanner_divergences (
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    bar_open_ms INTEGER NOT NULL,
    bar_close_ms INTEGER NOT NULL,
    items_json TEXT NOT NULL,
    PRIMARY KEY (symbol, tf)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_scanner_divergences_tf
    ON scanner_divergences (tf, bar_open_ms, symbol);

CREATE TABLE IF NOT EXISTS scanner_peak_dump (
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    bar_open_ms INTEGER NOT NULL,
    bar_close_ms INTEGER NOT NULL,
    items_json TEXT NOT NULL,
    PRIMARY KEY (symbol, tf)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_scanner_peak_dump_tf
    ON scanner_peak_dump (tf, bar_open_ms, symbol);

CREATE TABLE IF NOT EXISTS scanner_reversal_1d (
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    bar_open_ms INTEGER NOT NULL,
    bar_close_ms INTEGER NOT NULL,
    items_json TEXT NOT NULL,
    PRIMARY KEY (symbol, tf)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_scanner_reversal_1d_tf
    ON scanner_reversal_1d (tf, bar_open_ms, symbol);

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
    ts_ticker_ms INTEGER NOT NULL DEFAULT 0,
    ts_mark_ms INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (symbol, ts_ms)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_market_context_ts
    ON market_context (ts_ms DESC);

CREATE TABLE IF NOT EXISTS latest_quotes (
    symbol TEXT PRIMARY KEY,
    last_price REAL,
    price_change_pct_24h REAL,
    volume_24h_usdt REAL,
    ts_ticker_ms INTEGER NOT NULL DEFAULT 0,
    mark_price REAL,
    index_price REAL,
    funding_rate REAL,
    next_funding_ts INTEGER,
    ts_mark_ms INTEGER NOT NULL DEFAULT 0,
    open_interest REAL,
    open_interest_usdt REAL,
    ts_oi_ms INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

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

CREATE INDEX IF NOT EXISTS idx_force_orders_symbol_ts_price_side
    ON force_orders (symbol, ts_ms, price, side);

CREATE INDEX IF NOT EXISTS idx_force_orders_ts
    ON force_orders (ts_ms);

CREATE UNIQUE INDEX IF NOT EXISTS idx_force_orders_dedup
    ON force_orders (symbol, ts_ms, side, price, qty);

CREATE TABLE IF NOT EXISTS htf_cache (
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    close_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY(symbol,tf,close_ms)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_htf_cache_close
    ON htf_cache (close_ms);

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
    force_orders_dropped INTEGER NOT NULL DEFAULT 0,
    oi_points_written INTEGER NOT NULL,
    oi_errors INTEGER NOT NULL DEFAULT 0,
    cpu_pct REAL NOT NULL,
    loop_lag_p95_ms REAL NOT NULL,
    loop_lag_max_ms REAL NOT NULL DEFAULT 0.0,
    gc_pause_max_ms REAL NOT NULL DEFAULT 0.0,
    last_exchange_event_ms INTEGER NOT NULL DEFAULT 0,
    backfill_complete INTEGER NOT NULL,
    degraded INTEGER NOT NULL DEFAULT 0,
    degraded_reasons_json TEXT NOT NULL DEFAULT '[]',
    wal_busy INTEGER NOT NULL DEFAULT 0,
    wal_log INTEGER NOT NULL DEFAULT 0,
    wal_checkpointed INTEGER NOT NULL DEFAULT 0,
    runtime_errors_json TEXT NOT NULL DEFAULT '{}',
    channel_ages_json TEXT NOT NULL DEFAULT '{}',
    orderbook_status_json TEXT NOT NULL DEFAULT '{}',
    spot_1d_ready INTEGER NOT NULL DEFAULT 0,
    spot_symbols_total INTEGER NOT NULL DEFAULT 0,
    tf_last_close_json TEXT NOT NULL DEFAULT '{}',
    tf_batch_state_json TEXT NOT NULL DEFAULT '{}',
    close_metrics_json TEXT NOT NULL DEFAULT '{}',
    build_info_json TEXT NOT NULL DEFAULT '{}',
    worker_errors INTEGER NOT NULL DEFAULT 0,
    dead_letter_count INTEGER NOT NULL DEFAULT 0,
    pending_evaluations INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS alerts (
    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_id TEXT UNIQUE NOT NULL,
    plan_id TEXT,
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    module TEXT NOT NULL,
    severity TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    bar_ts INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL DEFAULT 0,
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
    reason TEXT NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_trade_plans_created
    ON trade_plans (created_at_ms DESC);

CREATE INDEX IF NOT EXISTS idx_zone_lookup ON trade_plans(symbol,tf,created_at_ms);
CREATE UNIQUE INDEX IF NOT EXISTS idx_profile_zone ON trade_plans(
    json_extract(meta_json,'$.zone_id'),
    COALESCE(json_extract(meta_json,'$.zone_epoch'), ''),
    tf,
    direction
) WHERE expires_at_ms=0 AND json_valid(meta_json);

CREATE TABLE IF NOT EXISTS signal_outcomes (
    cancel_reason TEXT,
    entry_mode TEXT NOT NULL DEFAULT 'AUTO_LIMIT',
    engine_cohort TEXT NOT NULL DEFAULT 'unclassified'
        CHECK(engine_cohort IN ('profile_2026','unclassified')),
    resolution_tf TEXT,
    liquidity_class TEXT NOT NULL DEFAULT 'unknown',
    plan_id TEXT PRIMARY KEY REFERENCES trade_plans(plan_id) ON DELETE CASCADE,
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    direction TEXT NOT NULL,
    strategy TEXT NOT NULL,
    structure_type TEXT NOT NULL,
    entry_source TEXT,
    tp_source TEXT,
    tradable_on_bingx INTEGER NOT NULL DEFAULT 0,
    entry_price REAL NOT NULL,
    sl_price REAL NOT NULL,
    tp1_price REAL,
    tp_price REAL NOT NULL,
    planned_net_rr REAL,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN (
        'PENDING','ACTIVE','HIT_TP','HIT_SL','CANCELLED_BEFORE_FILL',
        'EXPIRED_NO_FILL','EXPIRED_OPEN','INCOMPLETE'
    )),
    tp1_hit INTEGER NOT NULL DEFAULT 0,
    tp1_hit_at_ms INTEGER,
    same_bar_conflict INTEGER NOT NULL DEFAULT 0,
    filled_at_ms INTEGER,
    filled_bar_ts INTEGER,
    resolved_at_ms INTEGER,
    resolved_price REAL,
    result_r REAL,
    oms_result_r REAL,
    oms_be_hit INTEGER NOT NULL DEFAULT 0,
    mfe_r REAL,
    mae_r REAL,
    excursion_formula TEXT NOT NULL DEFAULT 'price_risk',
    grid_state_json TEXT,
    last_checked_ts INTEGER,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outcomes_status_created
    ON signal_outcomes (status, created_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_outcomes_tf_status ON signal_outcomes (tf, status);
CREATE INDEX IF NOT EXISTS idx_outcomes_created ON signal_outcomes (created_at_ms DESC);

CREATE TABLE IF NOT EXISTS decision_traces (
    trace_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    market TEXT NOT NULL DEFAULT 'futures',
    tf TEXT NOT NULL,
    bar_open_ts INTEGER NOT NULL,
    bar_close_ts INTEGER NOT NULL,
    evaluated_at_ms INTEGER NOT NULL,
    verdict TEXT NOT NULL,
    plan_id TEXT,
    expires_at_ms INTEGER NOT NULL DEFAULT 0,
    observations_json TEXT NOT NULL DEFAULT '[]',
    reasons_json TEXT NOT NULL DEFAULT '[]',
    metrics_json TEXT NOT NULL DEFAULT '{}',
    calc_window INTEGER NOT NULL DEFAULT 500
);

CREATE INDEX IF NOT EXISTS idx_decision_traces_sym_tf_bar
    ON decision_traces (symbol, market, tf, bar_open_ts DESC);

CREATE INDEX IF NOT EXISTS idx_decision_traces_plan
    ON decision_traces (plan_id);

CREATE INDEX IF NOT EXISTS idx_decision_traces_eval
    ON decision_traces (evaluated_at_ms);

CREATE TABLE IF NOT EXISTS external_feed_snapshots (
    feed_key TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    fetched_at_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS spot_instruments (
    symbol TEXT PRIMARY KEY,
    exchange_id TEXT NOT NULL,
    base TEXT NOT NULL,
    quote TEXT NOT NULL,
    futures_symbol TEXT,
    is_active INTEGER NOT NULL DEFAULT 1,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_spot_instruments_futures
    ON spot_instruments (futures_symbol);

CREATE TABLE IF NOT EXISTS spot_candles_1d (
    symbol TEXT NOT NULL,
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
    PRIMARY KEY (symbol, open_ts)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS structural_zones (
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    construct TEXT NOT NULL,
    direction TEXT NOT NULL,
    state TEXT NOT NULL,
    bottom REAL NOT NULL,
    top REAL NOT NULL,
    poc REAL NOT NULL,
    val REAL,
    vah REAL,
    structure_low REAL,
    structure_high REAL,
    start_ts INTEGER NOT NULL,
    end_ts INTEGER NOT NULL,
    confirmed_ts INTEGER NOT NULL,
    swept_ts INTEGER,
    trap_ts INTEGER,
    double_trap_ts INTEGER,
    first_touch_ts INTEGER,
    touches INTEGER NOT NULL,
    original_direction TEXT,
    flipped_direction TEXT,
    original_structure_low REAL,
    original_structure_high REAL,
    impulsive_break INTEGER NOT NULL DEFAULT 0,
    deepest_contact REAL,
    volume_source_tf TEXT NOT NULL DEFAULT '',
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (symbol, tf, zone_id)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_structural_zones_active
    ON structural_zones (symbol, tf, state);
"""

EXECUTION_SCHEMA_SQL = (
    JOURNAL_SCHEMA_SQL
    + """


CREATE TABLE IF NOT EXISTS consumed_plans (
    plan_id TEXT NOT NULL,
    account_id TEXT NOT NULL DEFAULT 'default',
    mode TEXT NOT NULL DEFAULT 'LIVE',
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    ts_ms INTEGER NOT NULL,
    PRIMARY KEY (account_id, mode, plan_id)
);

CREATE TABLE IF NOT EXISTS orders (
    client_order_id TEXT NOT NULL,
    account_id TEXT NOT NULL DEFAULT 'default',
    mode TEXT NOT NULL DEFAULT 'LIVE',
    exchange_order_id TEXT,
    trigger_order_id TEXT,
    tp1_price REAL,
    tp1_sent INTEGER NOT NULL DEFAULT 0,
    recovery_be_sent INTEGER NOT NULL DEFAULT 0,
    confirmed_money_risk TEXT,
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
    protection_pending INTEGER NOT NULL DEFAULT 0,
    event_ts_ms INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    raw_error TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (account_id, mode, symbol, position_side, client_order_id)
);

CREATE TABLE IF NOT EXISTS positions (
    account_id TEXT NOT NULL DEFAULT 'default',
    mode TEXT NOT NULL DEFAULT 'LIVE',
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
    origin TEXT NOT NULL DEFAULT 'UNKNOWN',
    opened_at_ms INTEGER NOT NULL DEFAULT 0,
    event_ts_ms INTEGER NOT NULL DEFAULT 0,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (account_id, mode, symbol, position_side)
);

CREATE TABLE IF NOT EXISTS fills (
    fill_id TEXT NOT NULL,
    account_id TEXT NOT NULL DEFAULT 'default',
    mode TEXT NOT NULL DEFAULT 'LIVE',
    client_order_id TEXT,
    exchange_order_id TEXT,
    symbol TEXT NOT NULL,
    position_side TEXT NOT NULL DEFAULT 'BOTH',
    side TEXT NOT NULL,
    price REAL NOT NULL,
    amount REAL NOT NULL,
    fee REAL,
    fee_currency TEXT NOT NULL DEFAULT 'USDT',
    ts_ms INTEGER NOT NULL,
    PRIMARY KEY (account_id, mode, symbol, position_side, fill_id)
);

CREATE TABLE IF NOT EXISTS fills_cursor (
    account_id TEXT NOT NULL DEFAULT 'default',
    mode TEXT NOT NULL DEFAULT 'LIVE',
    symbol TEXT NOT NULL,
    last_ts_ms INTEGER NOT NULL,
    last_fill_id TEXT NOT NULL DEFAULT '',
    pnl_dirty INTEGER NOT NULL DEFAULT 0,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (account_id, mode, symbol)
);

CREATE TABLE IF NOT EXISTS position_close_watermarks (
    account_id TEXT NOT NULL DEFAULT 'default',
    mode TEXT NOT NULL DEFAULT 'LIVE',
    symbol TEXT NOT NULL,
    position_side TEXT NOT NULL DEFAULT 'BOTH',
    last_closed_ts_ms INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, mode, symbol, position_side)
);

CREATE TABLE IF NOT EXISTS trades_pnl (
    trade_id TEXT NOT NULL,
    account_id TEXT NOT NULL DEFAULT 'default',
    mode TEXT NOT NULL DEFAULT 'LIVE',
    plan_id TEXT,
    symbol TEXT NOT NULL,
    position_side TEXT NOT NULL DEFAULT 'BOTH',
    side TEXT NOT NULL,
    entry_price REAL NOT NULL,
    exit_price REAL NOT NULL,
    amount REAL NOT NULL,
    gross_pnl REAL NOT NULL,
    fee_total REAL NOT NULL,
    fee_currency TEXT NOT NULL DEFAULT 'USDT',
    fee_incomplete INTEGER NOT NULL DEFAULT 0,
    close_origin TEXT NOT NULL DEFAULT 'BOT',
    net_pnl REAL NOT NULL,
    opened_at_ms INTEGER NOT NULL,
    closed_at_ms INTEGER NOT NULL,
    tf TEXT,
    setup_type TEXT,
    entry_origin TEXT,
    target_source TEXT,
    policy_version TEXT,
    mfe_pct REAL,
    mae_pct REAL,
    excursion_samples INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, mode, symbol, position_side, trade_id)
);

CREATE TABLE IF NOT EXISTS executor_heartbeat (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    account_id TEXT NOT NULL DEFAULT 'default',
    updated_at_ms INTEGER NOT NULL,
    mode TEXT NOT NULL,
    schema_version INTEGER NOT NULL DEFAULT 5,
    balance_age_ms INTEGER,
    entry_allowed INTEGER NOT NULL DEFAULT 0,
    block_reason TEXT NOT NULL DEFAULT '',
    reconciled INTEGER NOT NULL,
    last_reconcile_ms INTEGER NOT NULL,
    ws_orders_ok INTEGER NOT NULL,
    ws_positions_ok INTEGER NOT NULL,
    position_mode_synced INTEGER NOT NULL,
    auth_locked INTEGER NOT NULL DEFAULT 0,
    free_balance_usdt REAL NOT NULL,
    balance_updated_ms INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS oms_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL DEFAULT 'default',
    mode TEXT NOT NULL DEFAULT 'LIVE',
    severity TEXT NOT NULL,
    event_type TEXT NOT NULL,
    symbol TEXT NOT NULL DEFAULT '',
    message TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_oms_events_id
    ON oms_events (id ASC);

CREATE INDEX IF NOT EXISTS idx_orders_plan
    ON orders (account_id, mode, plan_id);
"""
)

DELIVERY_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS tg_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key TEXT UNIQUE,
    topic TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 1,
    text TEXT NOT NULL,
    photo_path TEXT,
    expires_at_ms INTEGER NOT NULL DEFAULT 0,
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


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    rows = conn.execute(f"PRAGMA table_info({table});").fetchall()
    return {str(r[1]) for r in rows}


def _add_column_if_missing(
    conn: sqlite3.Connection,
    table: str,
    column: str,
    definition: str,
) -> None:
    if column not in _table_columns(conn, table):
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition};")


def _copy_rows(
    conn: sqlite3.Connection, source: str, target: str, columns: set[str],
) -> None:
    """Copy only canonical columns between migration tables, preserving NOT NULL defaults."""
    if not columns or not all(name.isidentifier() for name in (source, target, *columns)):
        raise ValueError("Invalid migration identifier")
    target_info = {
        str(r[1]): (int(r[3]), r[4])
        for r in conn.execute(f'PRAGMA table_info("{target}");').fetchall()
    }
    ordered = sorted(columns)
    dest_names = ", ".join(f'"{name}"' for name in ordered)
    select_exprs: list[str] = []
    for name in ordered:
        notnull, dflt = target_info.get(name, (0, None))
        expr = f'"{name}"'
        if target == "signal_outcomes" and name == "engine_cohort":
            expr = "CASE engine_cohort WHEN 'legacy' THEN 'unclassified' ELSE engine_cohort END"
        elif target == "signal_outcomes" and name == "excursion_formula":
            expr = (
                "CASE excursion_formula WHEN 'legacy_fee_denom' THEN 'fee_denom' "
                "WHEN 'price_risk_v2' THEN 'price_risk' ELSE excursion_formula END"
            )
        if notnull and dflt is not None:
            expr = f"COALESCE({expr}, {dflt})"
        select_exprs.append(expr)
    statement = " ".join((
        "INSERT INTO", f'"{target}"', f"({dest_names})", "SELECT", ", ".join(select_exprs),
        "FROM", f'"{source}"',
    ))
    conn.execute(statement)


_JSON_OBJ_DEFAULT = "TEXT NOT NULL DEFAULT '{}'"


def migrate_market_schema(conn: sqlite3.Connection) -> None:
    """Upgrade market tables in the collector transaction."""
    version = int(conn.execute("PRAGMA user_version").fetchone()[0])
    if version > 8:
        raise RuntimeError(f"Unsupported market schema v{version}")
    _add_column_if_missing(conn, "trade_plans", "meta_json", _JSON_OBJ_DEFAULT)
    _add_column_if_missing(
        conn, "pending_evaluations", "attempts", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(
        conn, "pending_evaluations", "last_error", "TEXT NOT NULL DEFAULT ''"
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS eval_dead_letters (
            symbol TEXT NOT NULL,
            tf TEXT NOT NULL,
            open_ts INTEGER NOT NULL,
            attempts INTEGER NOT NULL,
            error_type TEXT NOT NULL,
            error_message TEXT NOT NULL,
            failed_at_ms INTEGER NOT NULL,
            PRIMARY KEY (symbol, tf, open_ts)
        ) WITHOUT ROWID;
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS structural_zones (
            symbol TEXT NOT NULL,
            tf TEXT NOT NULL,
            zone_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            construct TEXT NOT NULL,
            direction TEXT NOT NULL,
            state TEXT NOT NULL,
            bottom REAL NOT NULL,
            top REAL NOT NULL,
            poc REAL NOT NULL,
            val REAL,
            vah REAL,
            structure_low REAL,
            structure_high REAL,
            start_ts INTEGER NOT NULL,
            end_ts INTEGER NOT NULL,
            confirmed_ts INTEGER NOT NULL,
            swept_ts INTEGER,
            trap_ts INTEGER,
            double_trap_ts INTEGER,
            first_touch_ts INTEGER,
            touches INTEGER NOT NULL,
            original_direction TEXT,
            flipped_direction TEXT,
            original_structure_low REAL,
            original_structure_high REAL,
            impulsive_break INTEGER NOT NULL DEFAULT 0,
            deepest_contact REAL,
            volume_source_tf TEXT NOT NULL DEFAULT '',
            updated_at_ms INTEGER NOT NULL,
            PRIMARY KEY (symbol, tf, zone_id)
        ) WITHOUT ROWID;
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_structural_zones_active
            ON structural_zones (symbol, tf, state);
        """
    )
    conn.execute(
        """
        DELETE FROM force_orders
        WHERE id NOT IN (
            SELECT MIN(id) FROM force_orders GROUP BY symbol, ts_ms, side, price, qty
        );
        """
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_force_orders_dedup
            ON force_orders (symbol, ts_ms, side, price, qty);
        """
    )
    # Demo eligibility is not evidence of live trading availability.
    _add_column_if_missing(
        conn, "signal_outcomes", "tradable_on_bingx", "INTEGER NOT NULL DEFAULT 0"
    )
    for table, column in (
        ("instruments", "tradable_on_bingx_vst"),
        ("collector_health", "symbols_bingx_vst"),
        ("signal_outcomes", "tradable_on_bingx_vst"),
    ):
        if column in _table_columns(conn, table):
            conn.execute(f"ALTER TABLE {table} DROP COLUMN {column}")
    _add_column_if_missing(conn, "signal_outcomes", "cancel_reason", "TEXT")
    _add_column_if_missing(
        conn, "signal_outcomes", "entry_mode", "TEXT NOT NULL DEFAULT 'AUTO_LIMIT'"
    )
    if "engine_cohort" not in _table_columns(conn, "signal_outcomes"):
        for name, definition in (
            (
                "engine_cohort",
                "TEXT NOT NULL DEFAULT 'unclassified' "
                "CHECK(engine_cohort IN ('profile_2026','unclassified'))",
            ),
            ("resolution_tf", "TEXT"),
            ("liquidity_class", "TEXT NOT NULL DEFAULT 'unknown'"),
        ):
            _add_column_if_missing(conn, "signal_outcomes", name, definition)
        backfill_outcomes(conn)
    migrate_excursions = "excursion_formula" not in _table_columns(conn, "signal_outcomes")
    if migrate_excursions:
        _add_column_if_missing(
            conn, "signal_outcomes", "excursion_formula",
            "TEXT NOT NULL DEFAULT 'price_risk'",
        )
    ddl = conn.execute("SELECT sql FROM sqlite_master WHERE name='signal_outcomes'").fetchone()[0]
    if (
        "CANCELLED_BEFORE_FILL" not in ddl
        or "'INCOMPLETE'" not in ddl
        or "'unclassified'" not in ddl
        or "'price_risk'" not in ddl
    ):
        conn.execute("ALTER TABLE signal_outcomes RENAME TO old_outcomes")
        start = MARKET_SCHEMA_SQL.index("CREATE TABLE IF NOT EXISTS signal_outcomes")
        end = MARKET_SCHEMA_SQL.index("CREATE TABLE IF NOT EXISTS decision_traces", start)
        table, *indexes = MARKET_SCHEMA_SQL[start:end].strip().rstrip(";").split(";")
        conn.execute(table)
        old_cols = _table_columns(conn, "old_outcomes")
        columns = _table_columns(conn, "signal_outcomes") & old_cols
        _copy_rows(conn, "old_outcomes", "signal_outcomes", columns)
        conn.execute("DROP TABLE old_outcomes")
        for index in indexes:
            conn.execute(index)
    if migrate_excursions:
        backfill_excursions(conn)
    _add_column_if_missing(conn, "signal_outcomes", "oms_result_r", "REAL")
    _add_column_if_missing(
        conn, "signal_outcomes", "oms_be_hit", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(conn, "signal_outcomes", "grid_state_json", "TEXT")
    _add_column_if_missing(
        conn, "instruments", "tradable_on_bingx_live", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(conn, "instruments", "bingx_checked_ms", "INTEGER NOT NULL DEFAULT 0")
    _add_column_if_missing(conn, "market_context", "ts_ticker_ms", "INTEGER NOT NULL DEFAULT 0")
    _add_column_if_missing(conn, "market_context", "ts_mark_ms", "INTEGER NOT NULL DEFAULT 0")
    _add_column_if_missing(
        conn, "collector_health", "force_orders_dropped", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(conn, "collector_health", "oi_errors", "INTEGER NOT NULL DEFAULT 0")
    _add_column_if_missing(
        conn, "collector_health", "degraded_reasons_json", "TEXT NOT NULL DEFAULT '[]'"
    )
    _add_column_if_missing(
        conn, "collector_health", "channel_ages_json", _JSON_OBJ_DEFAULT
    )
    _add_column_if_missing(
        conn, "collector_health", "orderbook_status_json", _JSON_OBJ_DEFAULT
    )
    _add_column_if_missing(conn, "collector_health", "spot_1d_ready", "INTEGER NOT NULL DEFAULT 0")
    _add_column_if_missing(
        conn, "collector_health", "spot_symbols_total", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(
        conn, "collector_health", "tf_last_close_json", _JSON_OBJ_DEFAULT
    )
    _add_column_if_missing(
        conn, "collector_health", "tf_batch_state_json", _JSON_OBJ_DEFAULT
    )
    _add_column_if_missing(
        conn, "collector_health", "close_metrics_json", _JSON_OBJ_DEFAULT
    )
    _add_column_if_missing(
        conn, "collector_health", "build_info_json", _JSON_OBJ_DEFAULT
    )
    _add_column_if_missing(
        conn, "collector_health", "worker_errors", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(
        conn, "collector_health", "dead_letter_count", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(
        conn, "collector_health", "pending_evaluations", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(conn, "trade_plans", "meta_json", _JSON_OBJ_DEFAULT)
    _add_column_if_missing(
        conn, "pending_evaluations", "attempts", "INTEGER NOT NULL DEFAULT 0"
    )
    _add_column_if_missing(
        conn, "pending_evaluations", "last_error", "TEXT NOT NULL DEFAULT ''"
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS eval_dead_letters (
            symbol TEXT NOT NULL,
            tf TEXT NOT NULL,
            open_ts INTEGER NOT NULL,
            attempts INTEGER NOT NULL,
            error_type TEXT NOT NULL,
            error_message TEXT NOT NULL,
            failed_at_ms INTEGER NOT NULL,
            PRIMARY KEY (symbol, tf, open_ts)
        ) WITHOUT ROWID;
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS structural_zones (
            symbol TEXT NOT NULL,
            tf TEXT NOT NULL,
            zone_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            construct TEXT NOT NULL,
            direction TEXT NOT NULL,
            state TEXT NOT NULL,
            bottom REAL NOT NULL,
            top REAL NOT NULL,
            poc REAL NOT NULL,
            val REAL,
            vah REAL,
            structure_low REAL,
            structure_high REAL,
            start_ts INTEGER NOT NULL,
            end_ts INTEGER NOT NULL,
            confirmed_ts INTEGER NOT NULL,
            swept_ts INTEGER,
            trap_ts INTEGER,
            double_trap_ts INTEGER,
            first_touch_ts INTEGER,
            touches INTEGER NOT NULL,
            original_direction TEXT,
            flipped_direction TEXT,
            original_structure_low REAL,
            original_structure_high REAL,
            impulsive_break INTEGER NOT NULL DEFAULT 0,
            deepest_contact REAL,
            volume_source_tf TEXT NOT NULL DEFAULT '',
            updated_at_ms INTEGER NOT NULL,
            PRIMARY KEY (symbol, tf, zone_id)
        ) WITHOUT ROWID;
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_structural_zones_active
            ON structural_zones (symbol, tf, state);
        """
    )
    conn.execute(
        """
        DELETE FROM force_orders
        WHERE id NOT IN (
            SELECT MIN(id) FROM force_orders GROUP BY symbol, ts_ms, side, price, qty
        );
        """
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_force_orders_dedup
            ON force_orders (symbol, ts_ms, side, price, qty);
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS latest_quotes (
            symbol TEXT PRIMARY KEY,
            last_price REAL,
            price_change_pct_24h REAL,
            volume_24h_usdt REAL,
            ts_ticker_ms INTEGER NOT NULL DEFAULT 0,
            mark_price REAL,
            index_price REAL,
            funding_rate REAL,
            next_funding_ts INTEGER,
            ts_mark_ms INTEGER NOT NULL DEFAULT 0,
            open_interest REAL,
            open_interest_usdt REAL,
            ts_oi_ms INTEGER NOT NULL DEFAULT 0
        ) WITHOUT ROWID;
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS external_feed_snapshots (
            feed_key TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            fetched_at_ms INTEGER NOT NULL,
            payload_json TEXT NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS decision_traces (
            trace_id TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            market TEXT NOT NULL DEFAULT 'futures',
            tf TEXT NOT NULL,
            bar_open_ts INTEGER NOT NULL,
            bar_close_ts INTEGER NOT NULL,
            evaluated_at_ms INTEGER NOT NULL,
            verdict TEXT NOT NULL,
            plan_id TEXT,
            expires_at_ms INTEGER NOT NULL DEFAULT 0,
            observations_json TEXT NOT NULL DEFAULT '[]',
            reasons_json TEXT NOT NULL DEFAULT '[]',
            metrics_json TEXT NOT NULL DEFAULT '{}',
            calc_window INTEGER NOT NULL DEFAULT 500
        );
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_decision_traces_sym_tf_bar "
        "ON decision_traces (symbol, market, tf, bar_open_ts DESC);"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_decision_traces_plan ON decision_traces (plan_id);"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_decision_traces_eval "
        "ON decision_traces (evaluated_at_ms);"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_force_orders_ts ON force_orders (ts_ms);")
    conn.execute("DROP INDEX IF EXISTS idx_force_orders_symbol_ts_price;")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_force_orders_symbol_ts_price_side "
        "ON force_orders (symbol, ts_ms, price, side);"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_htf_cache_close ON htf_cache (close_ms);")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS spot_instruments (
            symbol TEXT PRIMARY KEY,
            exchange_id TEXT NOT NULL,
            base TEXT NOT NULL,
            quote TEXT NOT NULL,
            futures_symbol TEXT,
            is_active INTEGER NOT NULL DEFAULT 1,
            updated_at_ms INTEGER NOT NULL
        );
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_spot_instruments_futures "
        "ON spot_instruments (futures_symbol);"
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS spot_candles_1d (
            symbol TEXT NOT NULL,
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
            PRIMARY KEY (symbol, open_ts)
        ) WITHOUT ROWID;
        """
    )

    alert_cols = _table_columns(conn, "alerts")
    if "seq_id" not in alert_cols:
        conn.execute("ALTER TABLE alerts RENAME TO alerts_before_migration;")
        conn.execute(
            """
            CREATE TABLE alerts (
                seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                alert_id TEXT UNIQUE NOT NULL,
                plan_id TEXT,
                symbol TEXT NOT NULL,
                tf TEXT NOT NULL,
                module TEXT NOT NULL,
                severity TEXT NOT NULL,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                bar_ts INTEGER NOT NULL,
                expires_at_ms INTEGER NOT NULL DEFAULT 0,
                created_at_ms INTEGER NOT NULL
            );
            """
        )
        conn.execute(
            """
            INSERT INTO alerts (
                alert_id, plan_id, symbol, tf, module, severity, title, body,
                payload_json, bar_ts, expires_at_ms, created_at_ms
            )
            SELECT alert_id, NULL, symbol, tf, module, severity, title, body,
                   payload_json, bar_ts, 0, created_at_ms
            FROM alerts_before_migration
            ORDER BY created_at_ms ASC, rowid ASC;
            """
        )
        conn.execute("DROP TABLE alerts_before_migration;")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_alerts_created ON alerts (created_at_ms DESC);"
        )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_alerts_seq ON alerts (seq_id ASC);")
    if version < 7:
        # Backfill plan_id & expires_at_ms on archived alerts so Telegram skips expired archive
        conn.execute(
            """
            UPDATE alerts
            SET plan_id = json_extract(payload_json, '$.plan_id')
            WHERE plan_id IS NULL
              AND module = 'signals'
              AND json_valid(payload_json)
              AND json_extract(payload_json, '$.plan_id') IS NOT NULL;
            """
        )
        conn.execute(
            """
            UPDATE alerts
            SET expires_at_ms = COALESCE(
                (SELECT tp.expires_at_ms FROM trade_plans tp WHERE tp.plan_id = alerts.plan_id),
                CASE
                    WHEN json_valid(payload_json)
                         AND json_extract(payload_json, '$.expires_at_ms') IS NOT NULL
                    THEN CAST(json_extract(payload_json, '$.expires_at_ms') AS INTEGER)
                    ELSE alerts.created_at_ms + 3600000
                END
            )
            WHERE expires_at_ms = 0
              AND module = 'signals';
            """
        )
    if version < 8:
        conn.execute("PRAGMA user_version = 8;")
    idx_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_profile_zone'"
    ).fetchone()
    if idx_row is not None and "zone_epoch" not in str(idx_row[0] or ""):
        conn.execute("DROP INDEX idx_profile_zone;")
        conn.execute(
            """CREATE UNIQUE INDEX IF NOT EXISTS idx_profile_zone ON trade_plans(
                json_extract(meta_json,'$.zone_id'),
                COALESCE(json_extract(meta_json,'$.zone_epoch'), ''),
                tf,
                direction
            ) WHERE expires_at_ms=0 AND json_valid(meta_json);"""
        )


def _index_starts_with(conn: sqlite3.Connection, index_name: str, first_col: str) -> bool:
    rows = conn.execute(f"PRAGMA index_info({index_name});").fetchall()
    if not rows:
        return False
    return str(rows[0][2]) == first_col


def migrate_execution_schema(conn: sqlite3.Connection) -> None:
    """Idempotently migrate existing execution.db tables with nullable journal evidence."""
    # Reuse the canonical DDL so outdated primary keys and defaults are replaced atomically.
    version = int(conn.execute("PRAGMA user_version").fetchone()[0])
    if version > 5:
        raise RuntimeError(f"Unsupported execution schema v{version}")
    for table in (
        "consumed_plans",
        "orders",
        "positions",
        "fills",
        "position_close_watermarks",
        "trades_pnl",
        "fills_cursor",
        "executor_heartbeat",
        "oms_events",
    ):
        start = EXECUTION_SCHEMA_SQL.index(f"CREATE TABLE IF NOT EXISTS {table} (")
        ddl = EXECUTION_SCHEMA_SQL[start : EXECUTION_SCHEMA_SQL.index(";", start)]
        current = conn.execute(f"PRAGMA table_info({table})").fetchall()
        replacement = ddl.replace("IF NOT EXISTS ", "", 1)
        temp_name = f"temp_{table}_check"
        conn.execute(
            replacement.replace(f"CREATE TABLE {table} (", f"CREATE TEMP TABLE {temp_name} (", 1)
        )
        desired = conn.execute(f"PRAGMA temp.table_info({temp_name})").fetchall()
        conn.execute(f"DROP TABLE temp.{temp_name}")
        if [tuple(r) for r in desired] == [tuple(r) for r in current]:
            continue
        conn.execute(replacement.replace(f" {table} (", f" {table}_new (", 1))
        common = {r[1] for r in current} & {r[1] for r in desired}
        _copy_rows(conn, table, f"{table}_new", common)
        conn.execute(f"DROP TABLE {table}")
        conn.execute(f"ALTER TABLE {table}_new RENAME TO {table}")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_oms_events_id ON oms_events(id)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_orders_plan ON orders (account_id, mode, plan_id)"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_exchange_scope "
        "ON orders(account_id,mode,symbol,position_side,exchange_order_id) "
        "WHERE exchange_order_id IS NOT NULL AND exchange_order_id <> ''"
    )

    # Recreate composite indexes that lack the account_id prefix.
    if not _index_starts_with(conn, "idx_orders_symbol_status", "account_id"):
        conn.execute("DROP INDEX IF EXISTS idx_orders_symbol_status;")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_orders_symbol_status "
        "ON orders (account_id, mode, symbol, status);"
    )
    if not _index_starts_with(conn, "idx_fills_symbol_ts", "account_id"):
        conn.execute("DROP INDEX IF EXISTS idx_fills_symbol_ts;")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_fills_symbol_ts "
        "ON fills (account_id, mode, symbol, ts_ms DESC);"
    )
    if not _index_starts_with(conn, "idx_trades_pnl_closed", "account_id"):
        conn.execute("DROP INDEX IF EXISTS idx_trades_pnl_closed;")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_trades_pnl_closed "
        "ON trades_pnl (account_id, mode, closed_at_ms DESC);"
    )
    if version < 5:
        conn.execute("PRAGMA user_version = 5;")


def migrate_delivery_schema(conn: sqlite3.Connection) -> None:
    """Add missing delivery.db columns idempotently."""
    version = int(conn.execute("PRAGMA user_version").fetchone()[0])
    if version > 2:
        raise RuntimeError(f"Unsupported delivery schema v{version}")
    _add_column_if_missing(conn, "tg_outbox", "expires_at_ms", "INTEGER NOT NULL DEFAULT 0")
    if version < 2:
        conn.execute("PRAGMA user_version = 2;")
