"""Flask web server bootstrap for the REST API, SSE stream and Vue SPA."""

import logging
import os
import secrets
import threading

from flask import Flask, jsonify, make_response, request
from loguru import logger
from werkzeug.exceptions import NotFound

from module import log_stream
from module.app import Application
from module.web import api, events, sync_api
from module.web.auth import (
    AUTH_REQUIRED_KEY,
    LOGIN_SECRET_KEY,
    WEB_HOST_KEY,
    is_allowed_host,
    is_loopback_host,
)
from module.web.auth import login_manager as _login_manager
from module.web.auth import revoke_all_sessions

# Keep Werkzeug warnings/errors visible while suppressing noisy access logs.
logging.getLogger("werkzeug").setLevel(logging.WARNING)

_STATIC_FOLDER = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static"
)
_init_lock = threading.Lock()
_server_started = False

_flask_app = Flask(__name__, static_folder=_STATIC_FOLDER, static_url_path="/static")
_flask_app.secret_key = secrets.token_bytes(32)
_flask_app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
_flask_app.config["SESSION_COOKIE_HTTPONLY"] = True
_flask_app.config["MAX_CONTENT_LENGTH"] = 1 * 1024 * 1024  # 1 MiB
_flask_app.config[AUTH_REQUIRED_KEY] = False
_flask_app.config[LOGIN_SECRET_KEY] = ""
_flask_app.config[WEB_HOST_KEY] = "127.0.0.1"

_login_manager.init_app(_flask_app)
_flask_app.register_blueprint(api.api_bp)
_flask_app.register_blueprint(events.events_bp)
_flask_app.register_blueprint(sync_api.sync_bp)


@_flask_app.before_request
def _check_host_header():
    """Reject unexpected Host headers outside test mode."""
    if _flask_app.config.get("TESTING"):
        return None
    if not is_allowed_host():
        return (
            jsonify({"error": "invalid_host", "message": "host header rejected"}),
            400,
        )
    return None


@_flask_app.after_request
def _apply_security_headers(response):
    """Attach standard security headers to every HTTP response."""
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "no-referrer")
    return response


@_login_manager.unauthorized_handler
def unauthorized():
    """Return JSON 401 instead of an HTML redirect."""
    return jsonify({"error": "unauthorized", "message": "authentication required"}), 401


def _serve_index():
    """Serve the built SPA entry HTML."""
    try:
        response = make_response(_flask_app.send_static_file("ui/index.html"))
    except (NotFound, OSError) as exc:
        logger.warning(f"Web UI entry file unavailable: {exc}")
        return (
            jsonify(
                {
                    "error": "ui_not_built",
                    "message": "Web UI assets are missing. Run npm run build in web-ui/.",
                }
            ),
            503,
        )
    response.headers["Cache-Control"] = "no-cache"
    return response


@_flask_app.route("/")
@_flask_app.route("/login")
def index():
    """SPA entry point (login is handled inside the Vue app)."""
    return _serve_index()


def get_flask_app() -> Flask:
    """Get flask app instance."""
    return _flask_app


def run_web_server(app: Application):
    """Run the web server (preferring waitress in non-debug mode when installed)."""
    flask_app = get_flask_app()
    host = app.web_host
    port = app.web_port
    debug = bool(app.debug_web)

    if debug and not is_loopback_host(host):
        logger.warning(
            f"Refusing to enable Flask interactive debugger on non-loopback host "
            f"{host}; disabling debug mode."
        )
        debug = False

    if not debug:
        try:
            waitress = __import__("waitress")
        except ImportError:
            logger.warning(
                "waitress is not installed; falling back to Flask threaded dev server."
            )
        else:
            waitress.serve(flask_app, host=host, port=port, threads=32)
            return

    flask_app.run(
        host,
        port,
        debug=debug,
        use_reloader=False,
        threaded=True,
    )


def init_web(app: Application):
    """Configure auth and start the web server thread once."""
    global _server_started  # pylint: disable=global-statement
    raw_secret = app.web_login_secret
    login_secret = (
        raw_secret if isinstance(raw_secret, str) and raw_secret.strip() else ""
    )

    with _init_lock:
        old_secret = _flask_app.config.get(LOGIN_SECRET_KEY, "")
        if login_secret != old_secret:
            revoke_all_sessions()
        _flask_app.secret_key = secrets.token_bytes(32)
        _flask_app.config["TMD_APPLICATION"] = app
        _flask_app.config[AUTH_REQUIRED_KEY] = bool(login_secret)
        _flask_app.config[LOGIN_SECRET_KEY] = login_secret
        _flask_app.config["LOGIN_DISABLED"] = not bool(login_secret)
        _flask_app.config[WEB_HOST_KEY] = str(getattr(app, "web_host", "127.0.0.1"))
        _flask_app.config["SESSION_COOKIE_SECURE"] = bool(
            getattr(app, "web_cookie_secure", False)
        )

        if not login_secret and not is_loopback_host(_flask_app.config[WEB_HOST_KEY]):
            web_host = _flask_app.config[WEB_HOST_KEY]
            logger.error(
                f"web_login_secret is empty while web_host={web_host}; "
                "remote access will be blocked until web_login_secret is configured."
            )

        log_stream.register_app_secrets(app)
        log_stream.install_log_capture(level=str(getattr(app, "log_level", "INFO")))
        if not _flask_app.config.get("TESTING"):
            log_dir = str(getattr(app, "log_file_path", "") or "")
            if log_dir:
                log_stream.seed_from_file(os.path.join(log_dir, "tdl.log"))

        if _server_started:
            return
        _server_started = True

    threading.Thread(
        target=run_web_server,
        daemon=True,
        args=(app,),
    ).start()
