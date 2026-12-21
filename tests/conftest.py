"""Shared pytest fixtures keeping tests isolated from runtime ``log/tmd.db``."""

import pytest

from module import db as state_db
from module import task_store


@pytest.fixture(autouse=True)
def _isolate_state_db(tmp_path):
    """Redirect SQLite state to a temporary directory for every test."""
    db_file = str(tmp_path / "tmd_test.db")
    state_db.configure_db(db_file)
    task_store.configure_sqlite(db_file)
    yield
    task_store.configure(None)
    state_db.close_db(reset_path=True)
