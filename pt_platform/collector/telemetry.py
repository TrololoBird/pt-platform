"""Runtime telemetry tracker for pt-collector: CPU, event-loop lag, GC pauses, errors."""

from __future__ import annotations

import gc
import os
import resource
import time
from collections import deque


class CollectorTelemetry:
    """Tracks CPU %, loop lag p95/max, GC pause max, WAL checkpoint, and runtime errors."""

    def __init__(self, *, max_lag_samples: int = 600) -> None:
        self._lag_samples_ms: deque[float] = deque(maxlen=max_lag_samples)
        self._last_cpu_time = self._proc_cpu_time()
        self._last_wall_time = time.monotonic()
        self._last_cpu_pct = 0.0
        self._gc_start_s: float = 0.0
        self._gc_pause_max_ms: float = 0.0
        self._gc_installed = False
        self.runtime_errors: dict[str, int] = {}
        self.wal_checkpoint: tuple[int, int, int] = (0, 0, 0)
        self.degraded: bool = False

    @staticmethod
    def _proc_cpu_time() -> float:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        return float(usage.ru_utime + usage.ru_stime)

    def install_gc_hook(self) -> None:
        if not self._gc_installed:
            gc.callbacks.append(self._on_gc)
            self._gc_installed = True

    def uninstall_gc_hook(self) -> None:
        if self._gc_installed:
            if self._on_gc in gc.callbacks:
                gc.callbacks.remove(self._on_gc)
            self._gc_installed = False

    def _on_gc(self, phase: str, _info: dict[str, int]) -> None:
        now = time.perf_counter()
        if phase == "start":
            self._gc_start_s = now
        elif phase == "stop" and self._gc_start_s > 0.0:
            pause_ms = (now - self._gc_start_s) * 1000.0
            if pause_ms > self._gc_pause_max_ms:
                self._gc_pause_max_ms = pause_ms
            self._gc_start_s = 0.0

    def record_lag_ms(self, lag_ms: float) -> None:
        self._lag_samples_ms.append(max(lag_ms, 0.0))

    def record_error(self, bucket: str) -> None:
        self.runtime_errors[bucket] = self.runtime_errors.get(bucket, 0) + 1

    def sample_cpu_pct(self) -> float:
        now_wall = time.monotonic()
        now_cpu = self._proc_cpu_time()
        dt = now_wall - self._last_wall_time
        if dt > 0.05:
            cpus = max(os.cpu_count() or 1, 1)
            self._last_cpu_pct = ((now_cpu - self._last_cpu_time) / (dt * cpus)) * 100.0
            self._last_cpu_time = now_cpu
            self._last_wall_time = now_wall
        return self._last_cpu_pct

    def loop_lag_p95_ms(self) -> float:
        if not self._lag_samples_ms:
            return 0.0
        ordered = sorted(self._lag_samples_ms)
        return ordered[min(int(0.95 * len(ordered)), len(ordered) - 1)]

    def loop_lag_max_ms(self) -> float:
        return max(self._lag_samples_ms) if self._lag_samples_ms else 0.0

    @property
    def gc_pause_max_ms(self) -> float:
        return self._gc_pause_max_ms
