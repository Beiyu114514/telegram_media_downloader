"""Web UI for media downloader.

Serves the built Vue SPA plus the JSON/SSE API under /api/v1.
"""

import hashlib
import logging
import os
import threading

from flask import Flask, jsonify, make_response, request

from module.app import Application
from module.web import api, events
from module.web.auth import (
    AUTH_REQUIRED_KEY,
    LOGIN_SECRET_KEY,
)
from module.web.auth import login_manager as _login_manager

log = logging.getLogger("werkzeug")
log.setLevel(logging.ERROR)

_STATIC_FOLDER = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static"
)

_flask_app = Flask(__name__, static_folder=_STATIC_FOLDER, static_url_path="/static")
_flask_app.secret_key = "tdl"
_flask_app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
_flask_app.config["SESSION_COOKIE_HTTPONLY"] = True
_flask_app.config[AUTH_REQUIRED_KEY] = False
_flask_app.config[LOGIN_SECRET_KEY] = ""

_login_manager.init_app(_flask_app)
_flask_app.register_blueprint(api.api_bp)
_flask_app.register_blueprint(events.events_bp)


@_login_manager.unauthorized_handler
def unauthorized():
    """Return JSON 401 for API calls instead of an HTML redirect."""
    if request.path.startswith("/api/"):
        return (
            jsonify({"error": "unauthorized", "message": "authentication required"}),
            401,
        )
    return jsonify({"error": "unauthorized", "message": "authentication required"}), 401


def _serve_index():
    """Serve the built SPA entry HTML."""
    try:
        response = make_response(_flask_app.send_static_file("ui/index.html"))
    except Exception:  # pylint: disable=broad-except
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
    """Run the Flask development server."""
    get_flask_app().run(
        app.web_host,
        app.web_port,
        debug=app.debug_web,
        use_reloader=False,
        threaded=True,
    )


# pylint: disable = W0603
def init_web(app: Application):
    """Configure auth and start the web server thread."""
    login_secret = app.web_login_secret or ""
    _flask_app.secret_key = hashlib.sha256(
        (login_secret or "telegram-media-downloader").encode("utf-8")
    ).hexdigest()
    _flask_app.config["TMD_APPLICATION"] = app
    _flask_app.config[AUTH_REQUIRED_KEY] = bool(login_secret)
    _flask_app.config[LOGIN_SECRET_KEY] = login_secret
    _flask_app.config["LOGIN_DISABLED"] = not bool(login_secret)

    if app.debug_web:
        threading.Thread(target=run_web_server, args=(app,)).start()
    else:
        threading.Thread(
            target=run_web_server,
            daemon=True,
            args=(app,),
        ).start()
