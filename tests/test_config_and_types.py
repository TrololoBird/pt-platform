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
