"""CLI entrypoint for Prizrak Trade Platform (`python -m pt_platform --mode ...`)."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from dataclasses import replace
from pathlib import Path

import uvloop

from pt_platform.config import load_config


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )


def _install_stop_signals(request_stop: object) -> None:
    loop = asyncio.get_running_loop()
    if not callable(request_stop):
        return

    def _handler(_signum: int, _frame: object) -> None:
        loop.call_soon_threadsafe(request_stop)

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, _handler)


async def _run_collector(*, base_dir: Path | None, duration_s: float | None) -> None:
    from pt_platform.collector.service import CollectorService

    cfg = load_config(base_dir=base_dir)
    _configure_logging(cfg.log_level)
    service = CollectorService(cfg)
    _install_stop_signals(service.request_stop)
    await service.run(duration_s=duration_s)


async def _run_delivery(*, base_dir: Path | None, host: str | None, port: int | None) -> None:
    from pt_platform.delivery.service import run_delivery_service

    cfg = load_config(base_dir=base_dir)
    if host is not None or port is not None:
        cfg = replace(
            cfg,
            delivery=replace(
                cfg.delivery,
                host=host if host is not None else cfg.delivery.host,
                port=port if port is not None else cfg.delivery.port,
            ),
        )
    _configure_logging(cfg.log_level)
    await run_delivery_service(cfg)


async def _run_executor(*, base_dir: Path | None, duration_s: float | None) -> None:
    from pt_platform.execution.service import ExecutorService

    cfg = load_config(base_dir=base_dir)
    _configure_logging(cfg.log_level)
    service = ExecutorService(cfg)
    _install_stop_signals(service.request_stop)
    await service.run(duration_s=duration_s)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Prizrak Trade Platform")
    parser.add_argument(
        "--mode",
        choices=("collector", "delivery", "executor"),
        required=True,
        help="Process mode to launch",
    )
    parser.add_argument("--base-dir", type=Path, default=None)
    parser.add_argument("--duration-seconds", type=float, default=None)
    parser.add_argument("--host", type=str, default=None)
    parser.add_argument("--port", type=int, default=None)
    args = parser.parse_args(argv)

    if args.mode == "collector":
        uvloop.run(_run_collector(base_dir=args.base_dir, duration_s=args.duration_seconds))
        return 0
    if args.mode == "delivery":
        uvloop.run(_run_delivery(base_dir=args.base_dir, host=args.host, port=args.port))
        return 0
    if args.mode == "executor":
        uvloop.run(_run_executor(base_dir=args.base_dir, duration_s=args.duration_seconds))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
