"""The machine's saved broker and token, and where that token may be sent."""
from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from sessionweave_client import SavedConfig, SessionWeaveClient, load_saved_config, same_broker
from sessionweave_client.client import DEFAULT_BASE_URL


def write_config(home: Path, broker_url: str, token: str) -> Path:
    return write_raw(home, json.dumps({"broker_url": broker_url, "account_token": token}))


def write_raw(home: Path, text: str) -> Path:
    path = home / ".sessionweave" / "remote" / "config.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_load(home: Path) -> None:
    write_config(home, "https://saved.example", "swa_saved")
    expected = SavedConfig("https://saved.example", "swa_saved")
    assert load_saved_config() == expected
    assert load_saved_config(home) == expected


def test_load_from_another_home(home: Path, tmp_path: Path) -> None:
    other = tmp_path / "other"
    write_config(other, "https://other.example", "swa_other")
    assert load_saved_config(other) == SavedConfig("https://other.example", "swa_other")
    assert load_saved_config() is None


def test_token_is_not_in_repr(home: Path) -> None:
    write_config(home, "https://saved.example", "swa_saved")
    assert "swa_saved" not in repr(load_saved_config())


def test_missing_file_is_none(home: Path) -> None:
    assert load_saved_config() is None


def test_unreadable_file_is_none(home: Path) -> None:
    (home / ".sessionweave" / "remote" / "config.json").mkdir(parents=True)
    assert load_saved_config() is None


def test_non_utf8_file_is_none(home: Path) -> None:
    write_raw(home, "").write_bytes(b"\xff\xfe\x00")
    assert load_saved_config() is None


@pytest.mark.parametrize(
    "text",
    [
        "{not json",
        "",
        "null",
        "[]",
        "[" * 100_000,
        '{"broker_url": "https://saved.example"}',
        '{"account_token": "swa_saved"}',
        '{"broker_url": "", "account_token": "swa_saved"}',
        '{"broker_url": "https://saved.example", "account_token": "  "}',
        '{"broker_url": "https://saved.example", "account_token": 7}',
        '{"broker_url": null, "account_token": "swa_saved"}',
        '{"broker_url": "https://saved.example", "account_token": "swa_FAKE\\nx"}',
        '{"broker_url": "https://saved.example", "account_token": "swa_FAKE x"}',
        '{"broker_url": "https://saved.example", "account_token": "swa_FAKE\\u00e9"}',
    ],
)
def test_broken_file_is_none(home: Path, text: str) -> None:
    write_raw(home, text)
    assert load_saved_config() is None


@pytest.mark.parametrize(
    ("a", "b", "same"),
    [
        # the shared table
        ("https://b.example", "https://B.example:443/", True),
        ("https://b.example/mcp", "https://b.example", True),
        ("http://b.example", "https://b.example", False),
        ("https://b.example", "https://b.example:8443", False),
        ("https://b.example", "https://b.example.evil.com", False),
        ("https://b.example/a", "https://b.example", False),
        ("not a url", "not a url", False),
        # further edges
        ("http://b.example:80", "http://b.example", True),
        ("https://b.example/a/mcp/", "https://b.example/a", True),
        ("https://b.example/mcp/mcp", "https://b.example", False),
        ("https://b.example/a%2Fmcp", "https://b.example/a", False),
        ("https://b.example:0", "https://b.example", False),
        ("https://b.example:99999", "https://b.example:99999", False),
        ("https://b.example", "https://b.example\\@evil.com", False),
        ("ftp://b.example", "ftp://b.example", False),
        ("b.example", "b.example", False),
        ("https://", "https://", False),
        ("", "", False),
        ("https://[", "https://[", False),
    ],
)
def test_same_broker(a: str, b: str, same: bool) -> None:
    assert same_broker(a, b) is same
    assert same_broker(b, a) is same


def test_saved_token_is_never_sent_to_another_broker(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_config(home, "https://saved.example", "swa_saved")
    assert SessionWeaveClient("https://other.example")._account_token is None
    assert SessionWeaveClient("https://saved.example/mcp")._account_token == "swa_saved"
    assert SessionWeaveClient("https://saved.example", account_token="")._account_token is None
    monkeypatch.setenv("SW_URL", "https://other.example")
    assert SessionWeaveClient.from_saved()._account_token is None


def test_env_token_wins(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_config(home, "https://saved.example", "swa_saved")
    monkeypatch.setenv("SW_ACCOUNT_TOKEN", "swa_env")
    assert SessionWeaveClient("https://saved.example")._account_token == "swa_env"
    assert SessionWeaveClient("https://other.example")._account_token == "swa_env"


def test_blank_env_token_counts_as_unset(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_config(home, "https://saved.example", "swa_saved")
    monkeypatch.setenv("SW_ACCOUNT_TOKEN", "  ")
    assert SessionWeaveClient("https://saved.example")._account_token == "swa_saved"


def test_explicit_token_never_reads_the_file(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom(home: Path | None = None) -> SavedConfig | None:
        raise AssertionError("the saved file was read")

    monkeypatch.setattr("sessionweave_client.client.load_saved_config", boom)
    assert SessionWeaveClient(account_token="")._account_token is None
    assert SessionWeaveClient(account_token="swa_given")._account_token == "swa_given"


def test_default_base_url_is_unchanged(home: Path) -> None:
    write_config(home, "https://saved.example", "swa_saved")
    c = SessionWeaveClient()
    assert (c.base_url, c._account_token) == (DEFAULT_BASE_URL, None)


@pytest.mark.parametrize("saved_url", ["https://saved.example", "https://saved.example/mcp/"])
def test_from_saved_uses_the_saved_broker(home: Path, saved_url: str) -> None:
    write_config(home, saved_url, "swa_saved")
    c = SessionWeaveClient.from_saved()
    assert (c.base_url, c._account_token) == ("https://saved.example", "swa_saved")


def test_from_saved_prefers_sw_url(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_config(home, "https://saved.example", "swa_saved")
    monkeypatch.setenv("SW_URL", "https://SAVED.example:443/mcp/")
    c = SessionWeaveClient.from_saved()
    assert (c.base_url, c._account_token) == ("https://SAVED.example:443", "swa_saved")


def test_from_saved_without_anything_uses_the_default(home: Path) -> None:
    c = SessionWeaveClient.from_saved()
    assert (c.base_url, c._account_token) == (DEFAULT_BASE_URL, None)


async def test_from_saved_passes_arguments_on(home: Path) -> None:
    write_config(home, "https://saved.example", "swa_saved")
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={})

    async with SessionWeaveClient.from_saved(transport=httpx.MockTransport(handler)) as c:
        await c.me()
    assert seen[0].url.host == "saved.example"
    assert seen[0].headers["authorization"] == "Bearer swa_saved"
    async with SessionWeaveClient.from_saved(account_token="") as c:
        assert c._account_token is None
