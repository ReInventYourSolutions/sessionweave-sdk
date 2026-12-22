"""Remote session calls, via ``httpx.MockTransport``."""
from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from sessionweave_client import SessionWeaveClient

BASE = "http://relay.invalid"


def _client(seen: list[httpx.Request], *, token: str | None = "acct") -> SessionWeaveClient:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"ok": True})

    c = SessionWeaveClient(base_url=BASE, account_token=token)
    c._http = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url=BASE)
    return c


def _body(req: httpx.Request) -> Any:
    return json.loads(req.content) if req.content else None


@pytest.mark.asyncio
async def test_list() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.remote_sessions()
    r = seen[0]
    assert (r.method, r.url.path) == ("GET", "/v1/me/remote-sessions")
    assert r.headers["authorization"] == "Bearer acct"


@pytest.mark.asyncio
async def test_send_with_and_without_from() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.remote_send("rs-box", "run the tests")
        await c.remote_send("rs-box", "hi", from_rsid="rs-me")
    a, b = seen
    assert (a.method, a.url.path) == ("POST", "/v1/remote-sessions/rs-box/messages")
    assert _body(a) == {"text": "run the tests"}
    assert _body(b) == {"text": "hi", "from": "rs-me"}


@pytest.mark.asyncio
async def test_rename() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.remote_rename("rs-box", "db")
    r = seen[0]
    assert (r.method, r.url.path) == ("PATCH", "/v1/remote-sessions/rs-box")
    assert _body(r) == {"new_id": "db"}


@pytest.mark.asyncio
async def test_transcript_params_and_read_timeout() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.remote_transcript("rs-box")
        await c.remote_transcript("rs-box", after=7, wait=20)
        await c.remote_transcript("rs-box", wait=99)
    first, second, third = seen
    assert (first.method, first.url.path) == ("GET", "/v1/remote-sessions/rs-box/transcript")
    assert dict(first.url.params) == {"after": "0", "wait": "0"}
    assert dict(second.url.params) == {"after": "7", "wait": "20"}
    assert third.url.params["wait"] == "30"  # clamped to the broker's maximum
    assert second.extensions["timeout"]["read"] == 30.0


@pytest.mark.asyncio
async def test_permissions_and_answer() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.remote_permissions("rs-box")
        await c.remote_permission_answer("rs-box", "req_1", "allow")
    a, b = seen
    assert (a.method, a.url.path) == ("GET", "/v1/remote-sessions/rs-box/permissions")
    assert a.url.params["state"] == "pending"
    assert (b.method, b.url.path) == (
        "POST", "/v1/remote-sessions/rs-box/permissions/req_1/answer")
    assert _body(b) == {"decision": "allow"}


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["box", "rs-", "RS-box", "rs-Box", "rs-a/b", "rs-..", "", "@rs-box",
                                 "rs-" + "a" * 40, "rs--x"])
async def test_a_bad_rsid_raises_before_any_request(bad: str) -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        for call in (
            c.remote_send(bad, "x"), c.remote_rename(bad, "y"), c.remote_transcript(bad),
            c.remote_permissions(bad), c.remote_permission_answer(bad, "r", "allow"),
        ):
            with pytest.raises(ValueError, match="rs-"):
                await call
        with pytest.raises(ValueError, match="rs-"):
            await c.remote_send("rs-ok", "x", from_rsid=bad)
    assert seen == []


@pytest.mark.asyncio
async def test_other_bad_arguments() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        with pytest.raises(ValueError, match="decision"):
            await c.remote_permission_answer("rs-box", "r1", "maybe")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await c.remote_permission_answer("rs-box", "..", "allow")
        with pytest.raises(ValueError):
            await c.remote_permission_answer("rs-box", "a/b", "allow")
        with pytest.raises(ValueError, match="text"):
            await c.remote_send("rs-box", "")
        with pytest.raises(ValueError, match="new_id"):
            await c.remote_rename("rs-box", "")
    assert seen == []
