"""
SQLite utilities for Pynenc shared state management.

Provides small helpers for creating connections and simple cross-process
operations used by the test orchestrator/state components.
"""

import hashlib
import logging
import os
import re
import sqlite3
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class _ForkGuard:
    """
    Keeps this process from forking while another thread has a connection open.

    SQLite remembers in process memory which locks it holds, and a fork copies
    that memory but not the locks. A child forked in the middle of a write then
    waits for ever for a lock that nobody holds, or trusts one that it does not
    have and damages the file. Runners start workers while their other threads
    use SQLite, so the fork waits until those connections are closed.
    """

    #: Longer than the 30 s that a connection may wait for a busy database.
    MAX_WAIT_SECONDS = 60.0

    def __init__(self) -> None:
        self._reset()

    def _reset(self) -> None:
        self._changed = threading.Condition()
        self._open_by_thread: Counter[int] = Counter()
        self._forks = 0

    def open_connections(self, thread_id: int) -> int:
        """Number of connections that the given thread has open."""
        return self._open_by_thread[thread_id]

    def connection_opens(self) -> int:
        """
        Count a new connection, after any fork that is waiting to happen.

        A thread that already has one open goes ahead: the fork waits for it.

        :return: The id of the thread, to give back when the connection closes
        """
        thread_id = threading.get_ident()
        with self._changed:
            while self._forks and not self._open_by_thread[thread_id]:
                self._changed.wait()
            self._open_by_thread[thread_id] += 1
        return thread_id

    def connection_closed(self, thread_id: int) -> None:
        """Count a connection as closed and wake up a fork that waits for it."""
        with self._changed:
            self._open_by_thread[thread_id] -= 1
            if self._open_by_thread[thread_id] <= 0:
                del self._open_by_thread[thread_id]
            self._changed.notify_all()

    def before_fork(self) -> None:
        """Wait for the connections of other threads, then hold new ones back."""
        me = threading.get_ident()
        self._changed.acquire()
        self._forks += 1
        if not self._changed.wait_for(
            lambda: all(t == me or not n for t, n in self._open_by_thread.items()),
            timeout=self.MAX_WAIT_SECONDS,
        ):
            logger.warning(
                "Forking with SQLite connections open in other threads after "
                f"waiting {self.MAX_WAIT_SECONDS}s"
            )

    def after_fork_in_parent(self) -> None:
        """Let other threads open connections again."""
        self._forks -= 1
        self._changed.notify_all()
        self._changed.release()

    def after_fork_in_child(self) -> None:
        """Start clean: the threads of the parent do not exist in the child."""
        self._reset()


_fork_guard = _ForkGuard()
if hasattr(os, "register_at_fork"):  # not on Windows, which never forks
    os.register_at_fork(
        before=_fork_guard.before_fork,
        after_in_parent=_fork_guard.after_fork_in_parent,
        after_in_child=_fork_guard.after_fork_in_child,
    )


class SQLiteConnection:
    """
    A wrapper for sqlite3.Connection that adds retry logic to execute method.

    This wrapper delegates all methods to the underlying connection, but overrides
    execute to include exponential backoff retry on database lock errors.

    Unlike ``sqlite3.Connection``, leaving its ``with`` block also closes it.
    """

    def __init__(self, conn: sqlite3.Connection, thread_id: int | None = None) -> None:
        self._conn = conn
        self._guarded_thread_id = thread_id

    def close(self) -> None:
        """Close the connection. Closing it again does nothing."""
        self._conn.close()
        if self._guarded_thread_id is not None:
            thread_id, self._guarded_thread_id = self._guarded_thread_id, None
            _fork_guard.connection_closed(thread_id)

    def __del__(self) -> None:
        """Close a connection that was dropped without closing it."""
        if getattr(self, "_guarded_thread_id", None) is not None:
            self.close()

    def execute(
        self,
        sql: str,
        parameters: tuple[Any, ...] = (),
        /,
    ) -> sqlite3.Cursor:
        """
        Execute a SQL query with exponential backoff retry on database lock errors.

        :param sql: SQL query string
        :param parameters: Query parameters
        :return: Cursor from the successful execution
        """
        max_retries = 5
        initial_backoff = 0.1
        backoff = initial_backoff
        for attempt in range(max_retries + 1):
            try:
                return self._conn.execute(sql, parameters)
            except sqlite3.OperationalError as e:
                if "database is locked" in str(e) and attempt < max_retries:
                    logger.warning(
                        f"Database locked, retrying in {backoff}s (attempt {attempt + 1})"
                    )
                    time.sleep(backoff)
                    backoff *= 2
                else:
                    logger.error("SQLite operation failed: %s", e)
                    raise
        raise RuntimeError("Max retries exceeded for database operation")

    def __getattr__(self, name: str) -> Any:
        """Delegate all other attributes to the underlying connection."""
        return getattr(self._conn, name)

    def __enter__(self) -> "SQLiteConnection":
        """Enter context manager."""
        self._conn.__enter__()
        return self

    def __exit__(self, exc_type: type | None, exc_val: Any, exc_tb: Any) -> None:
        """Commit, or roll back after an error, and close the connection."""
        try:
            self._conn.__exit__(exc_type, exc_val, exc_tb)
        finally:
            self.close()


def create_sqlite_connection(sqlite_db_path: str | Path) -> SQLiteConnection:
    """
    Create and return a configured sqlite3.Connection for concurrent test use.

    The connection uses WAL journal mode and a busy timeout so concurrent
    clients are less likely to raise transient "database is locked" errors.

    :param sqlite_db_path: Path to the SQLite database file
    Use it in a ``with`` block, which commits and closes it. A thread must not
    start a process while it has a connection open itself.

    :return: A configured sqlite3.Connection
    """
    thread_id = _fork_guard.connection_opens()
    try:
        conn = sqlite3.connect(
            str(sqlite_db_path), timeout=30.0, check_same_thread=False
        )
    except BaseException:
        _fork_guard.connection_closed(thread_id)
        raise
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA cache_size=10000")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA busy_timeout=30000")
    except sqlite3.DatabaseError as e:
        # Non-fatal: some environments may not accept all pragmas
        logger.warning("PRAGMA configuration failed: %s", e)

    return SQLiteConnection(conn, thread_id)


def get_sqlite_sqlite_db_path(sqlite_db_path: str) -> str:
    """
    Get and validate the SQLite database path.

    :param sqlite_db_path: The configured database path
    :return: The validated database path
    :raises ValueError: If no database path is configured
    """
    if not sqlite_db_path:
        raise ValueError("SQLite database path must be configured.")

    sqlite_db_path_obj = Path(sqlite_db_path)
    sqlite_db_path_obj.parent.mkdir(parents=True, exist_ok=True)
    return str(sqlite_db_path_obj)


def sanitize_table_prefix(app_id: str) -> str:
    """
    Sanitize an app_id for safe use as a SQLite table name prefix.

    Replaces any character that is not alphanumeric or underscore with an
    underscore, prepends an underscore if the result starts with a digit,
    and always appends an 8-character hash of the original app_id.

    The hash prevents collisions when two different app_ids sanitize to the
    same string (e.g. ``my-app`` and ``my_app``), and also protects against
    a user accidentally choosing an app_id that looks like a previously
    sanitized value.

    :param str app_id: The application identifier to sanitize
    :return: A string safe for use in SQLite table names
    """
    sanitized = re.sub(r"[^a-zA-Z0-9_]", "_", app_id)
    if sanitized and sanitized[0].isdigit():
        sanitized = f"_{sanitized}"
    sanitized = sanitized or "_default"
    hash_suffix = hashlib.sha256(app_id.encode()).hexdigest()[:8]
    return f"{sanitized}_{hash_suffix}"


class TableNames:
    """Base class for app-scoped SQLite table name collections.

    Subclasses call ``super().__init__(app_id, component)`` where *component*
    is a short label such as ``"broker"`` or ``"state_backend"``.  The resulting
    :attr:`table_prefix` is the single source of truth used both when creating
    tables and when purging them, eliminating duplicated prefix strings.
    """

    def __init__(self, app_id: str, component: str) -> None:
        self.table_prefix: str = f"{sanitize_table_prefix(app_id)}__{component}"


def delete_tables_with_prefix(sqlite_db_path: str | Path, prefix: str) -> None:
    """
    Delete all data from tables in the SQLite database that start with the given prefix.

    Uses a short-lived connection and closes cursors promptly to avoid holding
    read cursors open which can cause 'database is locked' when other clients write.

    :param sqlite_db_path: Path to the SQLite database file
    :param prefix: Table name prefix to match
    """
    with create_sqlite_connection(sqlite_db_path) as conn:
        cursor = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE ?",
            (f"{prefix}%",),
        )
        try:
            tables = [row[0] for row in cursor.fetchall()]
        finally:
            try:
                cursor.close()
            except Exception:
                pass

        for table in tables:
            conn.execute(f"DELETE FROM {table}")
        conn.commit()
