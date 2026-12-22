"""Shared pytest fixtures keeping tests isolated from runtime ``log/tmd.db``."""

import pytest
from werkzeug.datastructures import Headers
from werkzeug.test import Client

from module import db as state_db
from module import task_store


@pytest.fixture(autouse=True)
def _default_csrf_header(monkeypatch):
    """Make Flask test-client mutations carry the web UI CSRF header."""
    original_open = Client.open

    def open_with_csrf(self, *args, **kwargs):
        if args and hasattr(args[0], "environ"):
            request_obj = args[0]
            request_obj.environ.setdefault("HTTP_X_REQUESTED_WITH", "XMLHttpRequest")
            return original_open(self, *args, **kwargs)
        headers = Headers(kwargs.get("headers") or {})
        if "X-Requested-With" not in headers:
            headers.add("X-Requested-With", "XMLHttpRequest")
        kwargs["headers"] = headers
        return original_open(self, *args, **kwargs)

    monkeypatch.setattr(Client, "open", open_with_csrf)


@pytest.fixture(autouse=True)
def _isolate_state_db(tmp_path):
    """Redirect SQLite state to a temporary directory for every test."""
    db_file = str(tmp_path / "tmd_test.db")
    state_db.configure_db(db_file)
    task_store.configure_sqlite(db_file)
    yield
    task_store.configure(None)
    state_db.close_db(reset_path=True)
