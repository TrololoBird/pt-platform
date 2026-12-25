"""Simple unit tests for configuration loading, JSON codec options, and deterministic IDs."""

from __future__ import annotations

from pathlib import Path

import pytest

from pt_platform.config import load_config
from pt_platform.core.json_codec import JSONDecodeError, dumps_str, loads
from pt_platform.core.types import Candle, TradePlan
from pt_platform.execution.oms import make_client_order_id


def test_load_config_from_env_and_toml_overrides(tmp_path: Path) -> None:
    env_file = tmp_path / "pt.env"
    env_file.write_text(
        "# Comment line\n"
        "\n"
        'PT_WEB_PORT="8877"\n'
        "PT_RISK_USDT='42.5'\n"
        "PT_KILL_SWITCH=true\n"
        "BINGX_VST_API_KEY=demo_key_123\n"
        "BINGX_VST_API_SECRET=demo_sec_456\n"
        "PT_LOG_LEVEL=debug\n",
        encoding="utf-8",
    )
    toml_file = tmp_path / "config.local.toml"
    toml_file.write_text(
        "[bar_limits]\n"
        "5m = 450\n"
        "1h = 720\n\n"
        "[collector]\n"
        "ws_max_streams_per_shard = 150\n",
        encoding="utf-8",
    )

    cfg = load_config(base_dir=tmp_path, env_path=env_file, toml_path=toml_file)
    assert cfg.delivery.port == 8877
    assert cfg.execution.risk_usdt == 42.5
    assert cfg.execution.kill_switch is True
    assert cfg.execution.api_key == "demo_key_123"
    assert cfg.execution.api_secret == "demo_sec_456"
    assert cfg.bar_limits["5m"] == 576
    assert cfg.bar_limits["1h"] == 720
    assert cfg.bar_limits["15m"] == 500
    assert cfg.collector.ws_max_streams_per_shard == 150
    assert cfg.log_level == "DEBUG"


def test_load_config_rejects_excessive_ws_shard_size(tmp_path: Path) -> None:
    toml_file = tmp_path / "bad.toml"
    toml_file.write_text("[collector]\nws_max_streams_per_shard = 250\n", encoding="utf-8")
    with pytest.raises(ValueError, match="ws_max_streams_per_shard"):
        load_config(base_dir=tmp_path, env_path=None, toml_path=toml_file)


def test_plan_id_client_order_id_stable() -> None:
    base_id = TradePlan.make_plan_id(
        symbol="ETH/USDT:USDT",
        tf="1h",
        strategy="profile_strategy",
        strategy_bar_ts=1_700_000_000_000,
        direction="LONG",
    )
    diff_dir = TradePlan.make_plan_id(
        symbol="ETH/USDT:USDT",
        tf="1h",
        strategy="profile_strategy",
        strategy_bar_ts=1_700_000_000_000,
        direction="SHORT",
    )
    diff_tf = TradePlan.make_plan_id(
        symbol="ETH/USDT:USDT",
        tf="4h",
        strategy="profile_strategy",
        strategy_bar_ts=1_700_000_000_000,
        direction="LONG",
    )
    assert len(base_id) == 24
    assert base_id != diff_dir
    assert base_id != diff_tf

    coid = make_client_order_id("abcd-1234-ef56-7890-aaaa-bbbb", "post_entry_long_suffix")
    assert len(coid) <= 36
    assert "-" not in coid
    assert coid.startswith("pt_abcd1234")


def test_json_codec_dataclass_indent_and_decode_error() -> None:
    candle = Candle(
        symbol="SOL/USDT:USDT",
        tf="15m",
        open_ts=1_700_000_000_000,
        close_ts=1_700_000_899_999,
        open=150.0,
        high=152.5,
        low=149.2,
        close=151.8,
        volume=10_000.0,
        quote_volume=1_510_000.0,
        taker_buy_quote_volume=820_000.0,
        trades_count=420,
    )
    pretty = dumps_str(candle, sort_keys=True, indent=True)
    assert "\n" in pretty
    decoded = loads(pretty)
    assert decoded["symbol"] == "SOL/USDT:USDT"
    assert decoded["trades_count"] == 420

    with pytest.raises(JSONDecodeError):
        loads(b"{malformed_json:")


def test_production_code_has_no_type_suppression() -> None:
    import ast
    import tokenize

    source = Path(__file__).resolve().parents[1] / "pt_platform"
    violations = []
    for path in sorted(source.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        violations.extend(
            (path.name, node.lineno, "assert")
            for node in ast.walk(tree)
            if isinstance(node, ast.Assert)
        )
        with path.open("rb") as stream:
            violations.extend(
                (path.name, token.start[0], token.string)
                for token in tokenize.tokenize(stream.readline)
                if token.type == tokenize.COMMENT
                and token.string.lstrip("# ").startswith(("type: ignore", "noqa"))
            )
    assert not violations


def test_timeframe_guard_checks_external_values() -> None:
    from pt_platform.core.types import TF_MS, is_timeframe

    assert all(is_timeframe(tf) for tf in TF_MS)
    for invalid in ("", "1w", "5M", None, 5, [], {}):
        assert not is_timeframe(invalid)


def test_load_config_reads_all_collector_execution_fields_and_max_stop_sync(
    tmp_path: Path,
) -> None:
    from dataclasses import fields

    from pt_platform.collector.service import CollectorService
    from pt_platform.config import ExecutionConfig
    from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
    from tests.test_profile_execution import _plan

    default_cfg = load_config(base_dir=tmp_path, env_path=None, toml_path=tmp_path / "missing.toml")
    assert default_cfg.execution.single_intraday_slot is True
    assert default_cfg.execution.enable_tp1_breakeven is True
    assert default_cfg.execution.max_exposure_usdt == 5_000.0
    assert default_cfg.execution.min_long_volume_24h_usdt == 5_000_000.0
    assert default_cfg.execution.min_stop_pct == 0.005
    assert default_cfg.execution.max_basis_pct == 0.015
    assert default_cfg.execution.max_collector_stale_s == 120.0
    assert default_cfg.execution.leverage == 5

    toml_file = tmp_path / "config.local.toml"
    toml_file.write_text(
        "[collector]\n"
        "ws_connect_timeout_s = 21.0\n"
        "ws_auto_ping_idle_s = 22.0\n"
        "ws_auto_ping_reply_s = 12.0\n"
        "ws_reconnect_min_s = 2.0\n"
        "ws_reconnect_max_s = 45.0\n"
        'timeframes = ["15m", "1h", "4h"]\n'
        "context_flush_interval_s = 75.0\n"
        "latest_quotes_flush_interval_s = 4.5\n"
        "candle_flush_interval_s = 0.5\n"
        "prune_interval_s = 420.0\n"
        "sqlite_busy_timeout_ms = 7500\n\n"
        "[execution]\n"
        "vst_sandbox = false\n"
        "hedged = true\n"
        "risk_usdt = 40.0\n"
        "risk_pct = 0.008\n"
        "max_open_positions = 4\n"
        "max_exposure_usdt = 6500.0\n"
        "single_intraday_slot = false\n"
        "enable_tp1_breakeven = false\n"
        "min_plan_created_at_ms = 1798000000000\n"
        "max_stop_pct = 0.15\n"
        "min_stop_pct = 0.007\n"
        "min_short_volume_24h_usdt = 30000000.0\n"
        "min_long_volume_24h_usdt = 8000000.0\n"
        "max_basis_pct = 0.02\n"
        "max_collector_stale_s = 90.0\n"
        "leverage = 7\n"
        "plan_poll_interval_s = 3.5\n"
        "kill_switch = true\n"
        "listen_key_refresh_ms = 900000\n"
        "ws_keep_alive_ms = 18000\n",
        encoding="utf-8",
    )
    cfg = load_config(base_dir=tmp_path, env_path=None, toml_path=toml_file)
    assert cfg.collector.ws_connect_timeout_s == 21.0
    assert cfg.collector.ws_auto_ping_idle_s == 22.0
    assert cfg.collector.ws_auto_ping_reply_s == 12.0
    assert cfg.collector.ws_reconnect_min_s == 2.0
    assert cfg.collector.ws_reconnect_max_s == 45.0
    assert cfg.collector.timeframes == ("15m", "1h", "4h")
    assert cfg.collector.context_flush_interval_s == 75.0
    assert cfg.collector.latest_quotes_flush_interval_s == 4.5
    assert cfg.collector.candle_flush_interval_s == 0.5
    assert cfg.collector.prune_interval_s == 420.0
    assert cfg.collector.sqlite_busy_timeout_ms == 7500
    assert cfg.execution.vst_sandbox is False
    assert cfg.execution.hedged is True
    assert cfg.execution.risk_usdt == 40.0
    assert cfg.execution.risk_pct == 0.008
    assert cfg.execution.max_open_positions == 4
    assert cfg.execution.max_exposure_usdt == 6500.0
    assert cfg.execution.single_intraday_slot is False
    assert cfg.execution.enable_tp1_breakeven is False
    assert cfg.execution.min_plan_created_at_ms == 1798000000000
    assert cfg.execution.max_stop_pct == 0.15
    assert cfg.execution.min_stop_pct == 0.007
    assert cfg.execution.min_short_volume_24h_usdt == 30_000_000.0
    assert cfg.execution.min_long_volume_24h_usdt == 8_000_000.0
    assert cfg.execution.max_basis_pct == 0.02
    assert cfg.execution.max_collector_stale_s == 90.0
    assert cfg.execution.leverage == 7
    assert cfg.execution.plan_poll_interval_s == 3.5
    assert cfg.execution.kill_switch is True
    assert cfg.execution.listen_key_refresh_ms == 900000
    assert cfg.execution.ws_keep_alive_ms == 18000
    assert cfg.execution.effective_max_stop_pct == 0.10

    env_file = tmp_path / "pt.env"
    env_file.write_text(
        "PT_TIMEFRAMES=5m,1h\n"
        "PT_BINGX_VST=true\n"
        "BINGX_VST_API_KEY=k_vst\n"
        "BINGX_VST_API_SECRET=s_vst\n"
        "PT_HEDGED=false\n"
        "PT_RISK_USDT=30.0\n"
        "PT_RISK_PCT=0.005\n"
        "PT_MAX_OPEN_POSITIONS=3\n"
        "PT_MAX_EXPOSURE_USDT=4500.0\n"
        "PT_MAX_STOP_PCT=0.09\n"
        "PT_MIN_STOP_PCT=0.006\n"
        "PT_MIN_SHORT_VOLUME_24H_USDT=26000000\n"
        "PT_MIN_LONG_VOLUME_24H_USDT=6500000\n"
        "PT_MAX_BASIS_PCT=0.012\n"
        "PT_MAX_COLLECTOR_STALE_S=150.0\n"
        "PT_LEVERAGE=3\n"
        "PT_PLAN_POLL_INTERVAL_S=4.0\n"
        "PT_ENABLE_TP1_BREAKEVEN=true\n"
        "PT_KILL_SWITCH=false\n"
        "PT_SINGLE_INTRADAY_SLOT=true\n"
        "PT_MIN_PLAN_CREATED_AT_MS=1798050000000\n"
        "PT_LISTEN_KEY_REFRESH_MS=1200000\n"
        "PT_WS_KEEP_ALIVE_MS=21000\n"
        "PT_SQLITE_BUSY_TIMEOUT_MS=8800\n",
        encoding="utf-8",
    )
    cfg_env = load_config(base_dir=tmp_path, env_path=env_file, toml_path=toml_file)
    assert cfg_env.collector.timeframes == ("5m", "1h")
    assert cfg_env.collector.sqlite_busy_timeout_ms == 8800
    assert cfg_env.execution.api_key == "k_vst"
    assert cfg_env.execution.api_secret == "s_vst"
    assert cfg_env.execution.vst_sandbox is True
    assert cfg_env.execution.hedged is False
    assert cfg_env.execution.risk_usdt == 30.0
    assert cfg_env.execution.risk_pct == 0.005
    assert cfg_env.execution.max_open_positions == 3
    assert cfg_env.execution.max_exposure_usdt == 4500.0
    assert cfg_env.execution.max_stop_pct == 0.09
    assert cfg_env.execution.min_stop_pct == 0.006
    assert cfg_env.execution.min_short_volume_24h_usdt == 26_000_000.0
    assert cfg_env.execution.min_long_volume_24h_usdt == 6_500_000.0
    assert cfg_env.execution.max_basis_pct == 0.012
    assert cfg_env.execution.max_collector_stale_s == 150.0
    assert cfg_env.execution.leverage == 3
    assert cfg_env.execution.plan_poll_interval_s == 4.0
    assert cfg_env.execution.enable_tp1_breakeven is True
    assert cfg_env.execution.kill_switch is False
    assert cfg_env.execution.single_intraday_slot is True
    assert cfg_env.execution.min_plan_created_at_ms == 1798050000000
    assert cfg_env.execution.listen_key_refresh_ms == 1200000
    assert cfg_env.execution.ws_keep_alive_ms == 21000
    for f in fields(ExecutionConfig):
        assert getattr(cfg_env.execution, f.name) != getattr(cfg.execution, f.name) or f.name in (
            "api_key",
            "api_secret",
        )

    collector = CollectorService(cfg)
    try:
        assert collector._policy.max_stop_pct == 0.10
    finally:
        collector._analysis.shutdown(cancel_futures=True)
        collector._writer.close()
        collector._ob_worker.close()

    # Plan with 12% stop exceeds effective 10% cap even when TOML asks for 0.15.
    from dataclasses import replace

    wide_plan = replace(_plan("1h"), entry_price=100.0, sl_price=88.0, tp_price=140.0)
    ev = evaluate_pre_trade_risk(
        plan=wide_plan,
        quote=BingXQuote(101.0, 102.0, 101.5, 1_000_000, 1_000_000),
        free_balance_usdt=1000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=cfg_env.execution,
        tradable_on_bingx=True,
        now_ms=1_000_000,
        live_volume_24h_usdt=10_000_000.0,
        live_ticker_ts_ms=1_000_000,
    )
    assert not ev.approved and ev.reason == "STOP_TOO_WIDE"

    bad_toml = tmp_path / "bad_tf.toml"
    bad_toml.write_text('[collector]\ntimeframes = ["5m", "1w"]\n', encoding="utf-8")
    with pytest.raises(ValueError, match="Unsupported collector timeframe"):
        load_config(base_dir=tmp_path, env_path=None, toml_path=bad_toml)

    bad_cutoff = tmp_path / "bad_cutoff.toml"
    bad_cutoff.write_text("[execution]\nmin_plan_created_at_ms = -1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="min_plan_created_at_ms must be >= 0"):
        load_config(base_dir=tmp_path, env_path=None, toml_path=bad_cutoff)

    bad_lev = tmp_path / "bad_lev.toml"
    bad_lev.write_text("[execution]\nleverage = 0\n", encoding="utf-8")
    with pytest.raises(ValueError, match="leverage must be >= 1"):
        load_config(base_dir=tmp_path, env_path=None, toml_path=bad_lev)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("true", True),
        ("TRUE", True),
        (" 1 ", True),
        ("yes", True),
        ("ON", True),
        ("false", False),
        ("FALSE", False),
        (" 0 ", False),
        ("no", False),
        ("OFF", False),
    ],
)
def test_strict_bool_parser_and_fail_closed_kill_switch(
    tmp_path: Path, raw: str, expected: bool
) -> None:
    from pt_platform.config import ExecutionConfig, _parse_bool

    assert ExecutionConfig().kill_switch is True
    empty_cfg = load_config(base_dir=tmp_path, env_path=None, toml_path=tmp_path / "missing.toml")
    assert empty_cfg.execution.kill_switch is True
    assert _parse_bool(raw) is expected

    env_file = tmp_path / "flag.env"
    env_file.write_text(f"PT_KILL_SWITCH={raw.strip()}\n", encoding="utf-8")
    cfg = load_config(base_dir=tmp_path, env_path=env_file, toml_path=tmp_path / "missing.toml")
    assert cfg.execution.kill_switch is expected


@pytest.mark.parametrize("bad_bool", ["treu", "TRUE;", "", "   ", "maybe", "2"])
def test_strict_bool_parser_rejects_typos_and_empty_env_values(
    tmp_path: Path, bad_bool: str
) -> None:
    env_file = tmp_path / "bad_bool.env"
    env_file.write_text(f"PT_KILL_SWITCH={bad_bool}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid boolean"):
        load_config(base_dir=tmp_path, env_path=env_file, toml_path=tmp_path / "missing.toml")


@pytest.mark.parametrize("bad_cutoff", ["1798000000", "12.5", "abc", ""])
def test_min_plan_created_at_ms_rejects_seconds_and_garbage(
    tmp_path: Path, bad_cutoff: str
) -> None:
    env_file = tmp_path / "bad_cutoff.env"
    env_file.write_text(f"PT_MIN_PLAN_CREATED_AT_MS={bad_cutoff}\n", encoding="utf-8")
    with pytest.raises(ValueError):
        load_config(base_dir=tmp_path, env_path=env_file, toml_path=tmp_path / "missing.toml")
