"""Authentication helpers for the web UI."""

import hmac
import ipaddress
from typing import Optional

from flask import current_app, request
from flask_login import LoginManager, UserMixin

AUTH_REQUIRED_KEY = "TMD_AUTH_REQUIRED"
LOGIN_SECRET_KEY = "TMD_LOGIN_SECRET"

login_manager = LoginManager()


class User(UserMixin):
    """Web Login User"""

    def __init__(self):
        self.sid = "root"

    @property
    def id(self):
        """ID"""
        return self.sid


@login_manager.user_loader
def load_user(_):
    """Load the single web user from the session id."""
    return User()


def auth_required() -> bool:
    """Whether a login password is configured."""
    return bool(current_app.config.get(AUTH_REQUIRED_KEY, False))


def is_loopback_request() -> bool:
    """Whether the current request originates from the local machine."""
    remote_addr = request.remote_addr or ""
    try:
        return ipaddress.ip_address(remote_addr).is_loopback
    except ValueError:
        return False


def mutation_authorized() -> bool:
    """Whether the current request may change configuration or control state.

    When no login password is configured, only loopback clients are trusted;
    remote clients must configure ``web_login_secret`` and sign in first.
    """
    return auth_required() or is_loopback_request()


def check_password(password: Optional[str]) -> bool:
    """Compare a submitted password with the configured login secret."""
    secret = current_app.config.get(LOGIN_SECRET_KEY, "")
    if not secret:
        return True
    if not isinstance(password, str) or not password:
        return False
    return hmac.compare_digest(password.encode("utf-8"), secret.encode("utf-8"))
