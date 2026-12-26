"""Configuration loader for Prizrak Trade Platform."""

from __future__ import annotations

import logging
import math
import os
import subprocess
import time
import tomllib
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from pt_platform.core.types import (
    COLLECTOR_TFS,
    CmeSessionMode,
    GridWeightingMode,
    Timeframe,
    is_timeframe,
)

_LOGGER = logging.getLogger("pt_platform.config")

DEFAULT_ENV_PATH = Path("/etc/pt-platform.env")
DEFAULT_LOCAL_TOML = Path("config.local.toml")

DEFAULT_BAR_LIMITS: dict[Timeframe, int] = {
    "1m": 300,
    "5m": 600,
    "15m": 500,
    "30m": 400,
    "1h": 600,
    "4h": 500,
    "1d": 500,
}


@dataclass(frozen=True, slots=True)
class DatabasePaths:
    """Paths to the three isolated single-writer SQLite WAL databases."""

    market_db: Path
    execution_db: Path
    delivery_db: Path


@dataclass(frozen=True, slots=True)
class CollectorConfig:
    """Layer A market collector transport, sharding, and rate-budget settings."""

    ws_market_url: str = "wss://fstream.binance.com/market/stream"
    ws_public_url: str = "wss://fstream.binance.com/public/stream"
    ws_max_streams_per_shard: int = 180
    ws_connect_timeout_s: float = 15.0
    ws_auto_ping_idle_s: float = 20.0
    ws_auto_ping_reply_s: float = 15.0
    ws_reconnect_min_s: float = 1.0
    ws_reconnect_max_s: float = 30.0
    timeframes: tuple[Timeframe, ...] = COLLECTOR_TFS
    backfill_concurrency: int = 8
    oi_poll_interval_s: float = 240.0
    oi_requests_per_sec: float = 2.3
    context_flush_interval_s: float = 60.0
    latest_quotes_flush_interval_s: float = 3.0
    candle_flush_interval_s: float = 0.3
    prune_interval_s: float = 300.0
    health_log_interval_s: float = 30.0
    sqlite_busy_timeout_ms: int = 5_000
    external_feeds_enabled: bool = True
    external_feeds_poll_interval_s: float = 300.0
    cme_session_mode: CmeSessionMode = "7-day"


@dataclass(frozen=True, slots=True)
class DeliveryConfig:
    """Web terminal and delivery service settings."""

    host: str = "127.0.0.1"
    port: int = 8765


DEFAULT_MONITORING_DENYLIST: tuple[str, ...] = (
    "BB",
    "JOE",
    "MANTRA",
    "RVN",
    "SAGA",
    "STRAX",
    "TNSR",
    "WAXP",
)
DEFAULT_MONITORING_DENYLIST_UPDATED_AT = "2026-12-24"


def is_symbol_in_monitoring_denylist(symbol: str, denylist: Collection[str]) -> bool:
    """Return True when symbol or its base asset matches the monitoring denylist."""
    if not denylist:
        return False
    norm = symbol.strip().upper()
    base = norm.split("/", 1)[0].split(":", 1)[0]
    denied = {item.strip().upper() for item in denylist if item.strip()}
    return norm in denied or base in denied


def monitoring_denylist_age_days(updated_at: str, *, today: date | None = None) -> int | None:
    """Return age in whole days of the ISO YYYY-MM-DD monitoring denylist snapshot."""
    raw = updated_at.strip()
    if not raw:
        return None
    try:
        snap_date = date.fromisoformat(raw)
    except ValueError:
        return None
    ref = today if today is not None else datetime.now(UTC).date()
    return max((ref - snap_date).days, 0)


@dataclass(frozen=True, slots=True)
class ExecutionConfig:
    """BingX LIVE USDT-M swap OMS and Pre-Trade Risk configuration."""

    api_key: str = ""
    api_secret: str = ""
    hedged: bool = False
    risk_usdt: float = 5.0
    risk_pct: float = 0.0025
    max_open_positions: int = 5
    max_exposure_usdt: float = 25_000.0
    max_stop_pct: float = 0.10
    min_stop_pct: float = 0.005
    min_short_volume_24h_usdt: float = 25_000_000.0
    min_long_volume_24h_usdt: float = 5_000_000.0
    max_basis_pct: float = 0.015
    max_collector_stale_s: float = 120.0
    leverage: int = 5
    plan_poll_interval_s: float = 2.0
    enable_tp1_breakeven: bool = True
    kill_switch: bool = True
    single_intraday_slot: bool = True
    min_plan_created_at_ms: int = 0
    listen_key_refresh_ms: int = 1_500_000
    ws_keep_alive_ms: int = 25_000
    stop_slippage_bps: float = 5.0
    max_concurrent_risk_pct: float = 0.02
    max_weekly_loss_pct: float = 0.05
    delisting_filter_enabled: bool = True
    monitoring_denylist: tuple[str, ...] = DEFAULT_MONITORING_DENYLIST
    monitoring_denylist_updated_at: str = DEFAULT_MONITORING_DENYLIST_UPDATED_AT
    leverage_mmr: float = 0.005
    liquidation_safety_margin: float = 0.02
    enable_setup2_range: bool = False
    setup2_min_rr: float = 3.0
    setup2_enforce_first_touch_side: bool = True
    enable_pp_early: bool = False
    enable_mtf_retest_entry: bool = False
    enable_multi_order_grid: bool = True
    grid_weighting_mode: GridWeightingMode = "notional_asymmetric"
    cancel_unfilled_grid_on_be: bool = True
    weekend_cancel_before_open_hours: float = 3.0
    enable_hedge_on_be: bool = True
    spot_pool_weights: tuple[float, float, float] = (0.333, 0.333, 0.334)

    @property
    def effective_max_stop_pct(self) -> float:
        """Canonical stop ceiling shared across collector publication and execution."""
        return min(0.10, self.max_stop_pct)


@dataclass(frozen=True, slots=True)
class PlatformConfig:
    """Top-level platform configuration."""

    base_dir: Path
    dbs: DatabasePaths
    bar_limits: dict[Timeframe, int] = field(default_factory=lambda: dict(DEFAULT_BAR_LIMITS))
    collector: CollectorConfig = field(default_factory=CollectorConfig)
    delivery: DeliveryConfig = field(default_factory=DeliveryConfig)
    execution: ExecutionConfig = field(default_factory=ExecutionConfig)
    log_level: str = "INFO"


def _parse_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE lines from an optional env file without mutating os.environ."""
    if not path.is_file():
        return {}
    result: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            result[key] = value
    return result


def _load_toml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    with path.open("rb") as fh:
        return tomllib.load(fh)


def _get_setting(
    key: str,
    env_map: dict[str, str],
    default: str,
) -> str:
    return os.environ.get(key) or env_map.get(key) or default


_BOOL_TRUE = frozenset({"1", "true", "yes", "on"})
_BOOL_FALSE = frozenset({"0", "false", "no", "off"})


def _lookup_env_setting(key: str, env_map: dict[str, str]) -> str | None:
    if key in os.environ:
        return os.environ[key]
    if key in env_map:
        return env_map[key]
    return None


def _parse_bool(raw: str) -> bool:
    norm = raw.strip().lower()
    if norm in _BOOL_TRUE:
        return True
    if norm in _BOOL_FALSE:
        return False
    raise ValueError(f"Invalid boolean value: {raw!r}")


def _parse_bool_setting(
    key: str, env_map: dict[str, str], toml_val: Any, *, default: bool
) -> bool:
    env_raw = _lookup_env_setting(key, env_map)
    if env_raw is not None:
        return _parse_bool(env_raw)
    if toml_val is not None:
        if isinstance(toml_val, bool):
            return toml_val
        if isinstance(toml_val, str):
            return _parse_bool(toml_val)
        raise ValueError(f"Invalid boolean config for {key}: {toml_val!r}")
    return default


def _parse_min_plan_cutoff_ms(env_map: dict[str, str], toml_val: Any) -> int:
    env_raw = _lookup_env_setting("PT_MIN_PLAN_CREATED_AT_MS", env_map)
    if env_raw is not None:
        stripped = env_raw.strip()
        if not stripped:
            raise ValueError("PT_MIN_PLAN_CREATED_AT_MS must not be empty")
        try:
            cutoff = int(stripped)
        except ValueError as exc:
            raise ValueError(f"Invalid PT_MIN_PLAN_CREATED_AT_MS: {env_raw!r}") from exc
    elif toml_val is not None:
        if isinstance(toml_val, bool) or not isinstance(toml_val, int):
            raise ValueError(f"min_plan_created_at_ms must be an integer, got {toml_val!r}")
        cutoff = toml_val
    else:
        cutoff = 0
    if cutoff < 0:
        raise ValueError(f"min_plan_created_at_ms must be >= 0, got {cutoff}")
    if 0 < cutoff < 1_000_000_000_000:
        raise ValueError(
            f"min_plan_created_at_ms must be in milliseconds (>= 1_000_000_000_000), got {cutoff}"
        )
    return cutoff


def _parse_cme_session_mode(env_map: dict[str, str], toml_val: Any) -> CmeSessionMode:
    raw = _lookup_env_setting("PT_CME_SESSION_MODE", env_map)
    val = raw.strip() if raw is not None else str(toml_val or "7-day").strip()
    if val == "5-day":
        return "5-day"
    if val == "7-day":
        return "7-day"
    raise ValueError(f"cme_session_mode must be '5-day' or '7-day', got {val!r}")


def _parse_grid_weighting_mode(env_map: dict[str, str], toml_val: Any) -> GridWeightingMode:
    raw = _lookup_env_setting("PT_GRID_WEIGHTING_MODE", env_map)
    val = raw.strip() if raw is not None else str(toml_val or "notional_asymmetric").strip()
    if val == "equal_risk":
        return "equal_risk"
    if val == "notional_asymmetric":
        return "notional_asymmetric"
    raise ValueError(
        f"grid_weighting_mode must be 'equal_risk' or 'notional_asymmetric', got {val!r}"
    )


def _finite_float(raw: str, *, name: str) -> float:
    val = float(raw)
    if not math.isfinite(val):
        raise ValueError(f"{name} must be finite, got {raw!r}")
    return val


def _parse_monitoring_denylist(
    env_map: dict[str, str], toml_val: Any
) -> tuple[str, ...]:
    env_raw = _lookup_env_setting("PT_MONITORING_DENYLIST", env_map)
    items: list[str]
    if env_raw is not None:
        items = [p.strip().upper() for p in env_raw.split(",") if p.strip()]
    elif toml_val is not None:
        if not isinstance(toml_val, (list, tuple)):
            raise ValueError("monitoring_denylist must be a list of symbols")
        items = [str(x).strip().upper() for x in toml_val if str(x).strip()]
    else:
        return DEFAULT_MONITORING_DENYLIST
    seen: list[str] = []
    for item in items:
        if item not in seen:
            seen.append(item)
    return tuple(seen)


def _parse_spot_pool_weights(
    env_map: dict[str, str], toml_val: Any
) -> tuple[float, float, float]:
    env_raw = _lookup_env_setting("PT_SPOT_POOL_WEIGHTS", env_map)
    items: list[float]
    if env_raw is not None:
        parts = [p.strip() for p in env_raw.split(",") if p.strip()]
        items = [float(p) for p in parts]
    elif toml_val is not None:
        if not isinstance(toml_val, list):
            raise ValueError("spot_pool_weights must be a 3-element list")
        items = [float(x) for x in toml_val]
    else:
        return (0.333, 0.333, 0.334)
    if (
        len(items) != 3
        or any((not math.isfinite(w)) or w <= 0.0 for w in items)
        or sum(items) > 1.0 + 1e-6
    ):
        raise ValueError(f"spot_pool_weights must have 3 positive weights summing <= 1.0: {items}")
    return (items[0], items[1], items[2])


def _parse_timeframes(env_raw: str | None, toml_val: Any) -> tuple[Timeframe, ...]:
    if env_raw is not None:
        items: list[Any] = [part.strip() for part in env_raw.split(",") if part.strip()]
    elif toml_val is not None:
        if not isinstance(toml_val, (list, tuple)):
            raise ValueError("collector.timeframes must be a list of timeframe strings")
        items = list(toml_val)
    else:
        return COLLECTOR_TFS
    result: list[Timeframe] = []
    for item in items:
        if not is_timeframe(item):
            raise ValueError(f"Unsupported collector timeframe: {item!r}")
        result.append(item)
    if not result:
        raise ValueError("collector.timeframes must not be empty")
    return tuple(result)


def load_config(
    *,
    base_dir: Path | None = None,
    env_path: Path | None = DEFAULT_ENV_PATH,
    toml_path: Path | None = None,
) -> PlatformConfig:
    """Load configuration from defaults, optional TOML, optional env file, and os.environ."""
    root = (base_dir or Path("/opt/pt-platform")).resolve()
    env_map = _parse_env_file(env_path) if env_path is not None else {}

    local_toml = toml_path if toml_path is not None else root / DEFAULT_LOCAL_TOML
    toml_data = _load_toml(local_toml)

    data_dir = Path(_get_setting("PT_DATA_DIR", env_map, str(root / "data")))
    dbs = DatabasePaths(
        market_db=Path(_get_setting("PT_MARKET_DB", env_map, str(data_dir / "market.db"))),
        execution_db=Path(_get_setting("PT_EXECUTION_DB", env_map, str(data_dir / "execution.db"))),
        delivery_db=Path(_get_setting("PT_DELIVERY_DB", env_map, str(data_dir / "delivery.db"))),
    )

    bar_limits = dict(DEFAULT_BAR_LIMITS)
    toml_limits = toml_data.get("bar_limits")
    if isinstance(toml_limits, dict):
        for tf_key, limit_val in toml_limits.items():
            if tf_key in bar_limits and isinstance(limit_val, int) and limit_val > 0:
                bar_limits[tf_key] = limit_val

    col_toml = toml_data.get("collector")
    col_cfg = col_toml if isinstance(col_toml, dict) else {}

    ws_max_streams = int(
        _get_setting(
            "PT_WS_MAX_STREAMS_PER_SHARD",
            env_map,
            str(col_cfg.get("ws_max_streams_per_shard", 180)),
        )
    )
    if not (1 <= ws_max_streams <= 200):
        raise ValueError(f"ws_max_streams_per_shard must be in [1, 200], got {ws_max_streams}")

    timeframes = _parse_timeframes(
        os.environ.get("PT_TIMEFRAMES") or env_map.get("PT_TIMEFRAMES") or None,
        col_cfg.get("timeframes"),
    )
    collector = CollectorConfig(
        ws_market_url=_get_setting(
            "PT_WS_MARKET_URL",
            env_map,
            str(col_cfg.get("ws_market_url", "wss://fstream.binance.com/market/stream")),
        ),
        ws_public_url=_get_setting(
            "PT_WS_PUBLIC_URL",
            env_map,
            str(col_cfg.get("ws_public_url", "wss://fstream.binance.com/public/stream")),
        ),
        ws_max_streams_per_shard=ws_max_streams,
        ws_connect_timeout_s=float(
            _get_setting(
                "PT_WS_CONNECT_TIMEOUT_S",
                env_map,
                str(col_cfg.get("ws_connect_timeout_s", 15.0)),
            )
        ),
        ws_auto_ping_idle_s=float(
            _get_setting(
                "PT_WS_AUTO_PING_IDLE_S",
                env_map,
                str(col_cfg.get("ws_auto_ping_idle_s", 20.0)),
            )
        ),
        ws_auto_ping_reply_s=float(
            _get_setting(
                "PT_WS_AUTO_PING_REPLY_S",
                env_map,
                str(col_cfg.get("ws_auto_ping_reply_s", 15.0)),
            )
        ),
        ws_reconnect_min_s=float(
            _get_setting(
                "PT_WS_RECONNECT_MIN_S",
                env_map,
                str(col_cfg.get("ws_reconnect_min_s", 1.0)),
            )
        ),
        ws_reconnect_max_s=float(
            _get_setting(
                "PT_WS_RECONNECT_MAX_S",
                env_map,
                str(col_cfg.get("ws_reconnect_max_s", 30.0)),
            )
        ),
        timeframes=timeframes,
        backfill_concurrency=int(
            _get_setting(
                "PT_BACKFILL_CONCURRENCY",
                env_map,
                str(col_cfg.get("backfill_concurrency", 8)),
            )
        ),
        oi_poll_interval_s=float(
            _get_setting(
                "PT_OI_POLL_INTERVAL_S",
                env_map,
                str(col_cfg.get("oi_poll_interval_s", 240.0)),
            )
        ),
        oi_requests_per_sec=float(
            _get_setting(
                "PT_OI_REQUESTS_PER_SEC",
                env_map,
                str(col_cfg.get("oi_requests_per_sec", 2.3)),
            )
        ),
        context_flush_interval_s=float(
            _get_setting(
                "PT_CONTEXT_FLUSH_INTERVAL_S",
                env_map,
                str(col_cfg.get("context_flush_interval_s", 60.0)),
            )
        ),
        latest_quotes_flush_interval_s=float(
            _get_setting(
                "PT_LATEST_QUOTES_FLUSH_INTERVAL_S",
                env_map,
                str(col_cfg.get("latest_quotes_flush_interval_s", 3.0)),
            )
        ),
        candle_flush_interval_s=float(
            _get_setting(
                "PT_CANDLE_FLUSH_INTERVAL_S",
                env_map,
                str(col_cfg.get("candle_flush_interval_s", 0.3)),
            )
        ),
        prune_interval_s=float(
            _get_setting(
                "PT_PRUNE_INTERVAL_S",
                env_map,
                str(col_cfg.get("prune_interval_s", 300.0)),
            )
        ),
        health_log_interval_s=float(
            _get_setting(
                "PT_HEALTH_LOG_INTERVAL_S",
                env_map,
                str(col_cfg.get("health_log_interval_s", 30.0)),
            )
        ),
        sqlite_busy_timeout_ms=int(
            _get_setting(
                "PT_SQLITE_BUSY_TIMEOUT_MS",
                env_map,
                str(col_cfg.get("sqlite_busy_timeout_ms", 5_000)),
            )
        ),
        external_feeds_enabled=_parse_bool_setting(
            "PT_EXTERNAL_FEEDS_ENABLED",
            env_map,
            col_cfg.get("external_feeds_enabled"),
            default=True,
        ),
        external_feeds_poll_interval_s=max(
            _finite_float(
                _get_setting(
                    "PT_EXTERNAL_FEEDS_POLL_INTERVAL_S",
                    env_map,
                    str(col_cfg.get("external_feeds_poll_interval_s", 300.0)),
                ),
                name="external_feeds_poll_interval_s",
            ),
            10.0,
        ),
        cme_session_mode=_parse_cme_session_mode(env_map, col_cfg.get("cme_session_mode")),
    )

    log_level = _get_setting("PT_LOG_LEVEL", env_map, str(toml_data.get("log_level", "INFO")))
    del_toml = toml_data.get("delivery")
    del_cfg = del_toml if isinstance(del_toml, dict) else {}
    delivery = DeliveryConfig(
        host=_get_setting("PT_WEB_HOST", env_map, str(del_cfg.get("host", "127.0.0.1"))),
        port=int(_get_setting("PT_WEB_PORT", env_map, str(del_cfg.get("port", 8765)))),
    )
    ex_toml = toml_data.get("execution")
    ex_cfg = ex_toml if isinstance(ex_toml, dict) else {}
    api_key = _get_setting("BINGX_LIVE_API_KEY", env_map, "") or _get_setting(
        "BINGX_API_KEY", env_map, ""
    )
    api_secret = _get_setting("BINGX_LIVE_API_SECRET", env_map, "") or _get_setting(
        "BINGX_API_SECRET", env_map, ""
    )
    kill_switch = _parse_bool_setting(
        "PT_KILL_SWITCH", env_map, ex_cfg.get("kill_switch"), default=True
    )
    min_plan_created_at_ms = _parse_min_plan_cutoff_ms(
        env_map, ex_cfg.get("min_plan_created_at_ms")
    )
    leverage = int(_get_setting("PT_LEVERAGE", env_map, str(ex_cfg.get("leverage", 5))))
    if leverage < 1:
        raise ValueError(f"leverage must be >= 1, got {leverage}")
    execution = ExecutionConfig(
        api_key=api_key,
        api_secret=api_secret,
        hedged=_parse_bool_setting("PT_HEDGED", env_map, ex_cfg.get("hedged"), default=False),
        risk_usdt=float(_get_setting("PT_RISK_USDT", env_map, str(ex_cfg.get("risk_usdt", 5.0)))),
        risk_pct=float(
            _get_setting("PT_RISK_PCT", env_map, str(ex_cfg.get("risk_pct", 0.0025)))
        ),
        max_open_positions=int(
            _get_setting("PT_MAX_OPEN_POSITIONS", env_map, str(ex_cfg.get("max_open_positions", 5)))
        ),
        max_exposure_usdt=float(
            _get_setting(
                "PT_MAX_EXPOSURE_USDT",
                env_map,
                str(ex_cfg.get("max_exposure_usdt", 25_000.0)),
            )
        ),
        max_stop_pct=float(
            _get_setting("PT_MAX_STOP_PCT", env_map, str(ex_cfg.get("max_stop_pct", 0.10)))
        ),
        min_stop_pct=float(
            _get_setting("PT_MIN_STOP_PCT", env_map, str(ex_cfg.get("min_stop_pct", 0.005)))
        ),
        min_short_volume_24h_usdt=float(
            _get_setting(
                "PT_MIN_SHORT_VOLUME_24H_USDT",
                env_map,
                str(ex_cfg.get("min_short_volume_24h_usdt", 25_000_000.0)),
            )
        ),
        min_long_volume_24h_usdt=float(
            _get_setting(
                "PT_MIN_LONG_VOLUME_24H_USDT",
                env_map,
                str(ex_cfg.get("min_long_volume_24h_usdt", 5_000_000.0)),
            )
        ),
        max_basis_pct=float(
            _get_setting("PT_MAX_BASIS_PCT", env_map, str(ex_cfg.get("max_basis_pct", 0.015)))
        ),
        max_collector_stale_s=float(
            _get_setting(
                "PT_MAX_COLLECTOR_STALE_S",
                env_map,
                str(ex_cfg.get("max_collector_stale_s", 120.0)),
            )
        ),
        leverage=leverage,
        enable_tp1_breakeven=_parse_bool_setting(
            "PT_ENABLE_TP1_BREAKEVEN", env_map, ex_cfg.get("enable_tp1_breakeven"), default=True
        ),
        plan_poll_interval_s=max(
            float(
                _get_setting(
                    "PT_PLAN_POLL_INTERVAL_S", env_map, str(ex_cfg.get("plan_poll_interval_s", 2.0))
                )
            ),
            0.25,
        ),
        kill_switch=kill_switch,
        single_intraday_slot=_parse_bool_setting(
            "PT_SINGLE_INTRADAY_SLOT", env_map, ex_cfg.get("single_intraday_slot"), default=True
        ),
        min_plan_created_at_ms=min_plan_created_at_ms,
        listen_key_refresh_ms=int(
            _get_setting(
                "PT_LISTEN_KEY_REFRESH_MS",
                env_map,
                str(ex_cfg.get("listen_key_refresh_ms", 1_500_000)),
            )
        ),
        ws_keep_alive_ms=int(
            _get_setting(
                "PT_WS_KEEP_ALIVE_MS",
                env_map,
                str(ex_cfg.get("ws_keep_alive_ms", 25_000)),
            )
        ),
        stop_slippage_bps=float(
            _get_setting(
                "PT_STOP_SLIPPAGE_BPS",
                env_map,
                str(ex_cfg.get("stop_slippage_bps", 5.0)),
            )
        ),
        max_concurrent_risk_pct=float(
            _get_setting(
                "PT_MAX_CONCURRENT_RISK_PCT",
                env_map,
                str(ex_cfg.get("max_concurrent_risk_pct", 0.02)),
            )
        ),
        max_weekly_loss_pct=float(
            _get_setting(
                "PT_MAX_WEEKLY_LOSS_PCT",
                env_map,
                str(ex_cfg.get("max_weekly_loss_pct", 0.05)),
            )
        ),
        delisting_filter_enabled=_parse_bool_setting(
            "PT_DELISTING_FILTER_ENABLED",
            env_map,
            ex_cfg.get("delisting_filter_enabled"),
            default=True,
        ),
        monitoring_denylist=_parse_monitoring_denylist(
            env_map, ex_cfg.get("monitoring_denylist")
        ),
        monitoring_denylist_updated_at=_get_setting(
            "PT_MONITORING_DENYLIST_UPDATED_AT",
            env_map,
            str(
                ex_cfg.get(
                    "monitoring_denylist_updated_at",
                    DEFAULT_MONITORING_DENYLIST_UPDATED_AT,
                )
            ),
        ).strip(),
        leverage_mmr=float(
            _get_setting(
                "PT_LEVERAGE_MMR",
                env_map,
                str(ex_cfg.get("leverage_mmr", 0.005)),
            )
        ),
        liquidation_safety_margin=float(
            _get_setting(
                "PT_LIQUIDATION_SAFETY_MARGIN",
                env_map,
                str(ex_cfg.get("liquidation_safety_margin", 0.02)),
            )
        ),
        enable_setup2_range=_parse_bool_setting(
            "PT_ENABLE_SETUP2_RANGE", env_map, ex_cfg.get("enable_setup2_range"), default=False
        ),
        setup2_min_rr=max(
            _finite_float(
                _get_setting("PT_SETUP2_MIN_RR", env_map, str(ex_cfg.get("setup2_min_rr", 3.0))),
                name="setup2_min_rr",
            ),
            1.0,
        ),
        setup2_enforce_first_touch_side=_parse_bool_setting(
            "PT_SETUP2_ENFORCE_FIRST_TOUCH_SIDE",
            env_map,
            ex_cfg.get("setup2_enforce_first_touch_side"),
            default=True,
        ),
        enable_pp_early=_parse_bool_setting(
            "PT_ENABLE_PP_EARLY", env_map, ex_cfg.get("enable_pp_early"), default=False
        ),
        enable_mtf_retest_entry=_parse_bool_setting(
            "PT_ENABLE_MTF_RETEST_ENTRY",
            env_map,
            ex_cfg.get("enable_mtf_retest_entry"),
            default=False,
        ),
        enable_multi_order_grid=_parse_bool_setting(
            "PT_ENABLE_MULTI_ORDER_GRID",
            env_map,
            ex_cfg.get("enable_multi_order_grid"),
            default=True,
        ),
        grid_weighting_mode=_parse_grid_weighting_mode(
            env_map, ex_cfg.get("grid_weighting_mode")
        ),
        cancel_unfilled_grid_on_be=_parse_bool_setting(
            "PT_CANCEL_UNFILLED_GRID_ON_BE",
            env_map,
            ex_cfg.get("cancel_unfilled_grid_on_be"),
            default=True,
        ),
        weekend_cancel_before_open_hours=max(
            _finite_float(
                _get_setting(
                    "PT_WEEKEND_CANCEL_BEFORE_OPEN_HOURS",
                    env_map,
                    str(ex_cfg.get("weekend_cancel_before_open_hours", 3.0)),
                ),
                name="weekend_cancel_before_open_hours",
            ),
            0.0,
        ),
        enable_hedge_on_be=_parse_bool_setting(
            "PT_ENABLE_HEDGE_ON_BE", env_map, ex_cfg.get("enable_hedge_on_be"), default=True
        ),
        spot_pool_weights=_parse_spot_pool_weights(env_map, ex_cfg.get("spot_pool_weights")),
    )
    bar_limits["5m"] = max(576, bar_limits["5m"])
    return PlatformConfig(
        base_dir=root,
        dbs=dbs,
        bar_limits=bar_limits,
        collector=collector,
        delivery=delivery,
        execution=execution,
        log_level=log_level.upper(),
    )


def capture_build_info(repo_dir: Path | None = None) -> dict[str, Any]:
    """Capture git revision, dirty flag (tracked + untracked pt_platform/), and start time."""
    fallback_root = Path(__file__).resolve().parents[1]
    root = repo_dir if repo_dir is not None and (repo_dir / ".git").exists() else fallback_root
    started_at_ms = int(time.time() * 1000)
    git_sha = ""
    git_dirty: bool | str = "UNKNOWN"
    try:
        sha_res = subprocess.run(
            ["/usr/bin/git", "rev-parse", "--short=12", "HEAD"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        if sha_res.returncode == 0:
            git_sha = sha_res.stdout.strip()
        else:
            _LOGGER.warning("git rev-parse returned %s in %s", sha_res.returncode, root)
        st_res = subprocess.run(
            ["/usr/bin/git", "status", "--porcelain", "--untracked-files=normal"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        if st_res.returncode == 0:
            dirty = False
            for line in st_res.stdout.splitlines():
                if not line:
                    continue
                if line.startswith("?? "):
                    rel = line[3:].strip().strip('"')
                    if rel == "pt_platform" or rel.startswith("pt_platform/"):
                        dirty = True
                        break
                else:
                    dirty = True
                    break
            git_dirty = dirty
        else:
            _LOGGER.warning("git status returned %s in %s", st_res.returncode, root)
            git_dirty = "UNKNOWN"
    except (OSError, subprocess.SubprocessError) as exc:
        _LOGGER.warning("Cannot read git build info in %s: %s", root, exc)
        git_dirty = "UNKNOWN"
    return {
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "started_at_ms": started_at_ms,
    }
