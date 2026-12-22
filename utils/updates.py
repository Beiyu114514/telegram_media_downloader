"""Utility module to check for new release of telegram-media-downloader"""

import json
from typing import Optional
from urllib.parse import quote

import requests  # type: ignore
from loguru import logger
from rich.console import Console
from rich.markdown import Markdown

from . import __version__


def _build_proxies(proxy_config: Optional[dict]) -> dict:
    """Build a requests proxies dict with URL-encoded credentials."""
    if not proxy_config or not isinstance(proxy_config, dict):
        return {}
    scheme = str(proxy_config.get("scheme") or "").strip()
    hostname = str(proxy_config.get("hostname") or "").strip()
    port = proxy_config.get("port")
    if not scheme or not hostname or not port:
        return {}
    auth = ""
    username = proxy_config.get("username")
    password = proxy_config.get("password")
    if username and password:
        auth = f"{quote(str(username), safe='')}:{quote(str(password), safe='')}@"
    url = f"{scheme}://{auth}{hostname}:{port}"
    return {"http": url, "https": url}


def _redact_proxy_creds(text: str, proxy_config: Optional[dict]) -> str:
    """Mask proxy credentials before logging exception strings."""
    if not proxy_config or not isinstance(proxy_config, dict):
        return text
    result = text
    for field in ("password", "username"):
        raw = proxy_config.get(field)
        if raw:
            secret = str(raw)
            result = result.replace(secret, "***").replace(
                quote(secret, safe=""), "***"
            )
    return result


def _parse_version(tag: str):
    """Parse a semantic version tag string into an integer tuple."""
    cleaned = tag.strip().lstrip("vV")
    parts = cleaned.split(".")
    try:
        return tuple(int(p) for p in parts)
    except ValueError:
        return None


# pylint: disable = C0301
def get_latest_release(proxy_config: Optional[dict] = None) -> dict:
    """
    Get the latest release information.

    :param proxy_config: A dictionary containing proxy configuration settings (default: None).
    :type proxy_config: dict
    :return: A dictionary containing the latest release information.
    :rtype: dict
    """
    headers: dict = {
        "Accept": "application/vnd.github+json",
        "User-Agent": f"telegram-media-downloader/{__version__}",
    }
    proxies = _build_proxies(proxy_config)
    try:
        response = requests.get(
            url="https://api.github.com/repos/Beiyu114514/telegram_media_downloader/releases/latest",
            headers=headers,
            proxies=proxies,
            timeout=10,
        )
        response.raise_for_status()
        latest_release = json.loads(response.text)
    except Exception as e:
        logger.warning(f"{_redact_proxy_creds(str(e), proxy_config)}")
        return {}

    if not isinstance(latest_release, dict):
        return {}
    tag_name = latest_release.get("tag_name")
    if not isinstance(tag_name, str) or not tag_name:
        return {}

    cur_ver = _parse_version(__version__)
    new_ver = _parse_version(tag_name)
    if cur_ver is not None and new_ver is not None:
        return latest_release if new_ver > cur_ver else {}

    if f"v{__version__}" != tag_name:
        return latest_release

    return {}


def check_for_updates(proxy_config: Optional[dict] = None):
    """Checks for new releases.

    Using Github API checks for new release and prints information of new release if available.
    """
    console = Console()
    try:
        latest_release = get_latest_release(proxy_config)
        if latest_release:
            name = latest_release.get("name") or latest_release.get("tag_name") or ""
            html_url = latest_release.get("html_url") or ""
            if html_url and not str(html_url).startswith("https://github.com/"):
                html_url = ""
            update_message: str = (
                f"## New version of Telegram-Media-Downloader is available - {name}\n"
                f"You are using an outdated version v{__version__} please pull in the changes using `git pull` or download the latest release.\n\n"
                f"Find more details about the latest release here - {html_url}"
            )
            console.print(Markdown(update_message))
    except Exception as e:
        logger.warning(f"{_redact_proxy_creds(str(e), proxy_config)}")
