"""A worker forked while another thread uses SQLite must get a database that works."""

import multiprocessing
import sqlite3
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest

from pynenc.util import sqlite_utils
from pynenc.util.sqlite_utils import create_sqlite_connection

pytestmark = [
    pytest.mark.skipif(
        "fork" not in multiprocessing.get_all_start_methods(),
        reason="this system cannot fork",
    ),
    # Python warns about forking with threads, which is what is under test
    pytest.mark.filterwarnings("ignore:.*fork.*:DeprecationWarning"),
]


@pytest.fixture
def db(tmp_path: Path) -> Iterator[Path]:
    path = tmp_path / "fork.db"
    with create_sqlite_connection(path) as conn:
        conn.execute("CREATE TABLE names (name TEXT)")
    yield path


def _insert(path: Path, name: str) -> None:
    with create_sqlite_connection(path) as conn:
        conn.execute("INSERT INTO names VALUES (?)", (name,))


def _names(path: Path) -> list[str]:
    with create_sqlite_connection(path) as conn:
        return [n for (n,) in conn.execute("SELECT name FROM names").fetchall()]


def _fork_insert(path: Path, name: str) -> int | None:
    """Insert from a forked child. None if the child got stuck."""
    child = multiprocessing.get_context("fork").Process(
        target=_insert, args=(path, name)
    )
    child.start()
    child.join(10)
    if child.is_alive():
        child.kill()
        child.join()
        return None
    return child.exitcode


def test_with_block_closes_the_connection(db: Path) -> None:
    with create_sqlite_connection(db) as conn:
        conn.execute("INSERT INTO names VALUES ('saved')")
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        conn.execute("SELECT 1")
    assert _names(db) == ["saved"]


def test_error_rolls_back_and_closes_the_connection(db: Path) -> None:
    with pytest.raises(ValueError), create_sqlite_connection(db) as conn:
        conn.execute("INSERT INTO names VALUES ('lost')")
        raise ValueError
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        conn.execute("SELECT 1")
    assert _names(db) == []


def test_worker_forked_during_a_write_of_another_thread_can_write(db: Path) -> None:
    writing, forking = threading.Event(), threading.Event()

    def write() -> None:
        with create_sqlite_connection(db) as conn:
            conn.execute("INSERT INTO names VALUES ('parent')")
            writing.set()
            forking.wait(0.5)  # never set: keeps the write open during the fork

    writer = threading.Thread(target=write)
    writer.start()
    assert writing.wait(10)
    exitcode = _fork_insert(db, "child")
    writer.join()

    assert exitcode == 0, "the worker could not write (None: it got stuck)"
    assert sorted(_names(db)) == ["child", "parent"]


def test_fork_goes_ahead_when_the_same_thread_has_a_connection_open(db: Path) -> None:
    """Waiting for itself would block the runner for ever."""
    with create_sqlite_connection(db):
        assert _fork_insert(db, "child") == 0


def test_connections_are_held_back_only_while_a_fork_waits(
    monkeypatch: pytest.MonkeyPatch, db: Path
) -> None:
    guard = sqlite_utils._ForkGuard()
    monkeypatch.setattr(sqlite_utils, "_fork_guard", guard)
    order: list[str] = []
    guard.before_fork()

    def open_one() -> None:
        with create_sqlite_connection(db):
            order.append("opened")

    other = threading.Thread(target=open_one)
    other.start()
    other.join(0.2)
    order.append("forked")
    guard.after_fork_in_parent()
    other.join(10)

    assert order == ["forked", "opened"]


def test_fork_does_not_wait_for_ever(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    guard = sqlite_utils._ForkGuard()
    monkeypatch.setattr(guard, "MAX_WAIT_SECONDS", 0.05)
    opened = threading.Thread(target=guard.connection_opens)
    opened.start()
    opened.join()

    guard.before_fork()
    guard.after_fork_in_parent()

    assert "Forking with SQLite connections open" in caplog.text


def test_dropped_connection_does_not_hold_up_forks(db: Path) -> None:
    create_sqlite_connection(db)
    assert not sqlite_utils._fork_guard.open_connections(threading.get_ident())
