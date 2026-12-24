"""Authentication helpers for the web UI.

Uses Flask-Login session cookies when ``web_login_secret`` is configured.
When no password is set, mutation requests (and non-loopback reads) are
restricted to loopback addresses so an exposed instance cannot be tampered
with remotely by default.
"""

import hmac
import ipaddress
import secrets
import threading
import time
from collections import OrderedDict
from typing import Optional
from urllib.parse import urlparse

from flask import current_app, request
from flask_login import LoginManager, UserMixin, current_user

AUTH_REQUIRED_KEY = "TMD_AUTH_REQUIRED"
LOGIN_SECRET_KEY = "TMD_LOGIN_SECRET"
WEB_HOST_KEY = "TMD_WEB_HOST"
SESSION_TTL_SECONDS = 7 * 24 * 3600
MAX_ACTIVE_SESSIONS = 256
_SESSION_SWEEP_INTERVAL_SECONDS = 60.0
MAX_PASSWORD_LENGTH = 1024
CSRF_HEADER = "X-Requested-With"
CSRF_HEADER_VALUE = "XMLHttpRequest"

login_manager = LoginManager()
_session_lock = threading.Lock()
_active_sessions: OrderedDict[str, float] = OrderedDict()
_last_session_sweep: float = 0.0


class User(UserMixin):
    """Single-user principal representing the web administrator."""

    def __init__(self, sid: str = ""):
        self.sid = sid

    def get_id(self) -> str:
        return self.sid


def _prune_sessions_locked(now: float) -> None:
    """Remove expired sessions while holding ``_session_lock``."""
    global _last_session_sweep  # pylint: disable=global-statement
    expired = [sid for sid, exp in _active_sessions.items() if exp <= now]
    for sid in expired:
        _active_sessions.pop(sid, None)
    _last_session_sweep = now


def create_session_user() -> User:
    """Issue a new random server-side session token."""
    sid = secrets.token_urlsafe(32)
    now = time.monotonic()
    with _session_lock:
        _prune_sessions_locked(now)
        _active_sessions[sid] = now + SESSION_TTL_SECONDS
        _active_sessions.move_to_end(sid)
        while len(_active_sessions) > MAX_ACTIVE_SESSIONS:
            _active_sessions.popitem(last=False)
    return User(sid)


def revoke_session(sid: Optional[str]) -> None:
    """Revoke a specific session token."""
    if not sid:
        return
    with _session_lock:
        _active_sessions.pop(sid, None)


def revoke_all_sessions() -> None:
    """Invalidate all active web sessions."""
    with _session_lock:
        _active_sessions.clear()


@login_manager.user_loader
def load_user(user_id: str) -> Optional[User]:
    """Load the web user only if the session id is active and unexpired."""
    if not user_id or not isinstance(user_id, str):
        return None
    now = time.monotonic()
    with _session_lock:
        if now - _last_session_sweep >= _SESSION_SWEEP_INTERVAL_SECONDS:
            _prune_sessions_locked(now)
        expires_at = _active_sessions.get(user_id)
        if expires_at is None or expires_at <= now:
            _active_sessions.pop(user_id, None)
            return None
        return User(user_id)


def auth_required() -> bool:
    """Whether a login password is configured."""
    return bool(current_app.config.get(AUTH_REQUIRED_KEY, False))


def is_loopback_host(host: str) -> bool:
    """Return True when a configured bind host represents loopback only."""
    normalized = (host or "").strip().strip("[]").lower()
    if normalized == "localhost":
        return True
    try:
        return ipaddress.ip_address(normalized).is_loopback
    except ValueError:
        return False


def is_loopback_request() -> bool:
    """Whether the current request originates from the local machine."""
    remote_addr = request.remote_addr or ""
    try:
        return ipaddress.ip_address(remote_addr).is_loopback
    except ValueError:
        return False


def is_allowed_host() -> bool:
    """Guard against DNS rebinding by validating the HTTP Host header."""
    raw_host = (request.host or "").strip()
    if not raw_host:
        return False
    # Parse hostname without port (supports IPv6 literals like [::1]:5000).
    try:
        parsed = urlparse(f"//{raw_host}")
        hostname = (parsed.hostname or "").lower()
    except ValueError:
        return False
    if not hostname:
        return False

    configured_host = (
        str(current_app.config.get(WEB_HOST_KEY, "") or "").strip().lower()
    )
    if hostname in ("127.0.0.1", "localhost", "::1"):
        return True
    if configured_host and configured_host not in ("0.0.0.0", "::"):
        return hostname == configured_host.strip("[]")
    return auth_required()


def is_same_origin_request() -> bool:
    """Reject cross-site state-changing browser requests.

    Browsers cannot attach a custom request header to a cross-site ``POST``
    without a CORS preflight, so ``X-Requested-With`` acts as the CSRF token.
    When Origin/Referer are present they must also match the request scheme and
    host exactly.
    """
    if (
        request.headers.get(CSRF_HEADER) or ""
    ).strip().lower() != CSRF_HEADER_VALUE.lower():
        return False

    sec_fetch_site = (request.headers.get("Sec-Fetch-Site") or "").strip().lower()
    if sec_fetch_site and sec_fetch_site not in ("same-origin", "none"):
        return False

    def _matches(raw_value: str) -> bool:
        try:
            parsed = urlparse(raw_value)
        except ValueError:
            return False
        if not parsed.netloc or parsed.username or parsed.password:
            return False
        return (
            parsed.scheme.lower() == request.scheme.lower()
            and parsed.netloc.lower() == (request.host or "").lower()
        )

    origin = (request.headers.get("Origin") or "").strip()
    if origin:
        return False if origin == "null" else _matches(origin)

    referer = (request.headers.get("Referer") or "").strip()
    if referer:
        return _matches(referer)

    # Non-browser clients (or older browsers) that already supplied the custom
    # header are considered same-origin; a forged header is not sendable by a
    # cross-site simple request.
    return True


def read_authorized() -> bool:
    """Whether the current request may read download/config state."""
    if auth_required():
        return bool(current_user.is_authenticated)
    configured_host = str(current_app.config.get(WEB_HOST_KEY, "") or "")
    if configured_host and not is_loopback_host(configured_host):
        return is_loopback_request()
    return True


def mutation_authorized() -> bool:
    """Whether the current request may change configuration or control state.

    When a login password is configured, require an authenticated user.
    Otherwise, only loopback clients are trusted.
    """
    if auth_required():
        return bool(current_user.is_authenticated)
    return is_loopback_request()


def check_password(password: Optional[str]) -> bool:
    """Compare a submitted password with the configured login secret (fail-closed)."""
    secret = current_app.config.get(LOGIN_SECRET_KEY, "")
    if not secret or not isinstance(secret, str):
        return False
    if (
        not isinstance(password, str)
        or not password
        or len(password) > MAX_PASSWORD_LENGTH
    ):
        return False
    try:
        password_bytes = password.encode("utf-8")
        secret_bytes = secret.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return hmac.compare_digest(password_bytes, secret_bytes)
