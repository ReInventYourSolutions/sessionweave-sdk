"""The broker and account token this machine saved when it was connected.

``~/.sessionweave/remote/config.json`` holds ``{"broker_url", "account_token"}``.
The token belongs to that broker only: see :func:`same_broker`.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import httpx

_DEFAULT_PORTS = {"http": 80, "https": 443}


@dataclass(frozen=True)
class SavedConfig:
    """What the file holds. ``account_token`` is a secret, kept out of ``repr``."""

    broker_url: str
    account_token: str = field(repr=False)


def load_saved_config(home: Path | None = None) -> SavedConfig | None:
    """The saved file under ``home`` (default: the user's), or ``None`` when it is
    missing, unreadable, not valid JSON, lacks a field or holds a token that is not
    printable ASCII without spaces. Never raises."""
    try:
        path = (home or Path.home()) / ".sessionweave" / "remote" / "config.json"
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RuntimeError):  # RuntimeError: no home, too deeply nested
        return None
    if not isinstance(data, dict):
        return None
    url, token = data.get("broker_url"), data.get("account_token")
    if not isinstance(url, str) or not isinstance(token, str):
        return None
    url, token = url.strip(), token.strip()
    # Printable ASCII without spaces: anything else is rejected by the HTTP
    # library with an error that quotes the whole header, token included.
    if not url or not token or not all("!" <= c <= "~" for c in token):
        return None
    return SavedConfig(url, token)


def _origin(url: str) -> tuple[str, bytes, int, bytes] | None:
    """``(scheme, host, port, path)`` of a broker URL, or ``None`` if it is not one.

    Parsed with ``httpx``, which also sends the requests: what is compared here is
    where the token would really go.
    """
    try:
        u = httpx.URL(url)
        scheme, host, port = u.scheme, u.raw_host.lower(), u.port
        path = u.raw_path.split(b"?", 1)[0]
    except (httpx.InvalidURL, ValueError, TypeError):
        return None
    # httpx lets through hosts that are none: a stray bracket, percent-encoded junk
    if scheme not in _DEFAULT_PORTS or not host or any(c in host for c in b"[]%"):
        return None
    if port is None:
        port = _DEFAULT_PORTS[scheme]
    if not 0 < port <= 65535:
        return None
    return scheme, host, port, path.rstrip(b"/").removesuffix(b"/mcp")


def same_broker(a: str, b: str) -> bool:
    """Whether two URLs name the same broker: same scheme, host (any case), effective
    port and path, ignoring trailing ``/`` and then one trailing ``/mcp``. False
    when either is not an http(s) URL."""
    first = _origin(a)
    return first is not None and first == _origin(b)
