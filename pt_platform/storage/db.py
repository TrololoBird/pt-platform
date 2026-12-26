"""Single-writer SQLite WAL wrapper and strict read-only connection pool."""

from __future__ import annotations

import logging
import queue
import sqlite3
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger("pt_platform.storage.db")


def _fetchall_raw(
    conn: sqlite3.Connection, sql: str, params: Sequence[Any]
) -> list[tuple[Any, ...]]:
    prev = conn.row_factory
    conn.row_factory = None
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.row_factory = prev


class DBWriter:
    """Single-writer SQLite WAL connection using BEGIN IMMEDIATE transactions."""

    def __init__(self, path: Path, *, busy_timeout_ms: int = 5_000) -> None:
        self._path = path
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._savepoint_seq = 0
        self._conn = sqlite3.connect(
            str(self._path),
            isolation_level=None,
            check_same_thread=False,
            timeout=busy_timeout_ms / 1000.0,
        )
        try:
            self._conn.row_factory = sqlite3.Row
            self._conn.execute("PRAGMA journal_mode = WAL;")
            self._conn.execute("PRAGMA synchronous = NORMAL;")
            self._conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)};")
            self._conn.execute("PRAGMA foreign_keys = ON;")
            self._conn.execute("PRAGMA temp_store = MEMORY;")
        except BaseException:
            self._conn.close()
            raise

    @property
    def path(self) -> Path:
        return self._path

    def init_schema(
        self,
        schema_sql: str,
        *,
        migrate_fn: Callable[[sqlite3.Connection], None] | None = None,
    ) -> None:
        """Apply idempotent DDL statements and optional migrations inside a transaction."""
        stmts = _split_sql(schema_sql)
        with self.transaction() as conn:
            if migrate_fn is None:
                for stmt in stmts:
                    conn.execute(stmt)
                return
            table_stmts: list[str] = []
            index_stmts: list[str] = []
            for stmt in stmts:
                head = " ".join(stmt.upper().split()[:3])
                if head.startswith(("CREATE INDEX ", "CREATE UNIQUE INDEX")):
                    index_stmts.append(stmt)
                else:
                    table_stmts.append(stmt)
            for stmt in table_stmts:
                conn.execute(stmt)
            migrate_fn(conn)
            for stmt in index_stmts:
                conn.execute(stmt)

    @contextmanager
    def _checkpoint_policy(self, defer: bool) -> Iterator[None]:
        """Leave checkpoint work to regular commits and the collector's passive prune."""
        if not defer:
            yield
            return
        previous = int(self._conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0])
        self._conn.execute("PRAGMA wal_autocheckpoint=0")
        try:
            yield
        finally:
            self._conn.execute(f"PRAGMA wal_autocheckpoint={previous}")

    @contextmanager
    def transaction(self, *, defer_checkpoint: bool = False) -> Iterator[sqlite3.Connection]:
        """Execute statements atomically inside BEGIN IMMEDIATE or a nested SAVEPOINT."""
        with self._lock:
            if self._conn.in_transaction:
                self._savepoint_seq += 1
                sp = f"pt_sp_{self._savepoint_seq}"
                self._conn.execute(f"SAVEPOINT {sp};")
                try:
                    yield self._conn
                except BaseException:
                    self._conn.execute(f"ROLLBACK TO SAVEPOINT {sp};")
                    raise
                finally:
                    self._conn.execute(f"RELEASE SAVEPOINT {sp};")
                return
            with self._checkpoint_policy(defer_checkpoint):
                self._conn.execute("BEGIN IMMEDIATE;")
                try:
                    yield self._conn
                except BaseException:
                    if self._conn.in_transaction:
                        self._conn.execute("ROLLBACK;")
                    raise
                if self._conn.in_transaction:
                    try:
                        self._conn.execute("COMMIT;")
                    except BaseException:
                        if self._conn.in_transaction:
                            self._conn.execute("ROLLBACK;")
                        raise

    def execute(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Cursor:
        with self._lock:
            return self._conn.execute(sql, params)

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(sql, params).fetchone()

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    def fetchall_tuples(self, sql: str, params: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
        with self._lock:
            return _fetchall_raw(self._conn, sql, params)

    def wal_checkpoint_passive(self) -> tuple[int, int, int]:
        """Run PRAGMA wal_checkpoint(PASSIVE) and return (busy, log, checkpointed)."""
        row = self.fetchone("PRAGMA wal_checkpoint(PASSIVE);")
        if row is None:
            return (0, 0, 0)
        return (int(row[0]), int(row[1]), int(row[2]))

    def try_consume_plan(
        self,
        *,
        plan_id: str,
        status: str,
        ts_ms: int,
        reason: str = "",
        account_id: str = "default",
        mode: str = "LIVE",
    ) -> bool:
        """Atomically record a plan_id in execution.db consumed_plans."""
        with self.transaction() as conn:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO consumed_plans (
                    plan_id, account_id, mode, status, reason, ts_ms
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (plan_id, account_id, mode, status, reason, ts_ms),
            )
            return cur.rowcount == 1

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> DBWriter:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class ReadOnlyPool:
    """Strict read-only SQLite connection pool (`mode=ro` + `PRAGMA query_only=ON`)."""

    def __init__(
        self,
        path: Path,
        *,
        pool_size: int = 4,
        busy_timeout_ms: int = 5_000,
    ) -> None:
        if pool_size < 1:
            raise ValueError("pool_size must be >= 1")
        if not path.is_file():
            raise FileNotFoundError(f"Read-only SQLite database does not exist: {path}")
        self._path = path.resolve()
        self._busy_timeout_ms = int(busy_timeout_ms)
        self._pool: queue.LifoQueue[sqlite3.Connection] = queue.LifoQueue(maxsize=pool_size)
        self._all_conns: list[sqlite3.Connection] = []
        try:
            for _ in range(pool_size):
                conn = self._open_ro_connection()
                self._all_conns.append(conn)
                self._pool.put(conn)
            self._observer_conn = self._open_ro_connection()
        except BaseException:
            for opened in self._all_conns:
                opened.close()
            raise
        self._observer_lock = threading.Lock()

    def _open_ro_connection(self) -> sqlite3.Connection:
        uri = f"{self._path.as_uri()}?mode=ro"
        conn = sqlite3.connect(
            uri,
            uri=True,
            isolation_level=None,
            check_same_thread=False,
            timeout=self._busy_timeout_ms / 1000.0,
        )
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA query_only = ON;")
            conn.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms};")
        except BaseException:
            conn.close()
            raise
        return conn

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        timeout_s = max(self._busy_timeout_ms / 1000.0, 1.0)
        try:
            conn = self._pool.get(timeout=timeout_s)
        except queue.Empty as exc:
            raise TimeoutError(
                f"Timed out after {timeout_s:.1f}s waiting for RO connection on {self._path.name}"
            ) from exc
        try:
            yield conn
        finally:
            try:
                if conn.in_transaction:
                    conn.rollback()
            except sqlite3.Error as exc:
                LOGGER.warning("ReadOnlyPool rollback failed on %s: %s", self._path.name, exc)
            finally:
                self._pool.put(conn)

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Row | None:
        with self.connection() as conn:
            return conn.execute(sql, params).fetchone()

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
        with self.connection() as conn:
            return conn.execute(sql, params).fetchall()

    def fetchall_tuples(self, sql: str, params: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
        with self.connection() as conn:
            return _fetchall_raw(conn, sql, params)

    def data_version(self) -> int:
        """Read PRAGMA data_version on a pinned RO observer connection."""
        with self._observer_lock:
            row = self._observer_conn.execute("PRAGMA data_version;").fetchone()
            return int(row[0]) if row is not None else 0

    def fetchone_observer(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Row | None:
        """Execute a lightweight metadata read on the dedicated RO observer connection."""
        with self._observer_lock:
            return self._observer_conn.execute(sql, params).fetchone()

    def close(self) -> None:
        with self._observer_lock:
            self._observer_conn.close()
        for conn in self._all_conns:
            conn.close()
        self._all_conns.clear()

    def __enter__(self) -> ReadOnlyPool:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def _split_sql(schema_sql: str) -> list[str]:
    return [stmt.strip() for stmt in schema_sql.split(";") if stmt.strip()]
