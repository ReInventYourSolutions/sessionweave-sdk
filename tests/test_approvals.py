"""Approval calls, via ``httpx.MockTransport``."""
from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from sessionweave_client import SessionWeaveClient
from sessionweave_client.client import Participant
from sessionweave_client.errors import SessionWeaveError

BASE = "http://relay.invalid"
RID = "agr_" + "0" * 16
LID = "ln_abc"


def _client(
    seen: list[httpx.Request], *, response: httpx.Response | None = None,
    token: str | None = "acct",
) -> SessionWeaveClient:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return response or httpx.Response(200, json={"ok": True})

    c = SessionWeaveClient(base_url=BASE, account_token=token)
    c._http = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url=BASE)
    return c


def _body(req: httpx.Request) -> Any:
    return json.loads(req.content) if req.content else None


def _mk(c: SessionWeaveClient) -> Participant:
    return Participant(c, session_id="s1", participant_id="p1", token="ptok", role="participant")


@pytest.mark.asyncio
async def test_request_approval() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await _mk(c).request_approval("network", "fetch docs")
    r = seen[0]
    assert (r.method, r.url.path) == ("POST", "/v1/sessions/s1/approvals")
    assert r.headers["authorization"] == "Bearer ptok"
    assert _body(r) == {"type": "network", "description": "fetch docs"}


@pytest.mark.asyncio
@pytest.mark.parametrize(("wait", "sent"), [(99, "30"), (-5, "0"), (2.5, "2.5")])
async def test_wait_approval_clamps(wait: float, sent: str) -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await _mk(c).wait_approval(RID, wait=wait)
    r = seen[0]
    assert (r.method, r.url.path) == ("GET", f"/v1/sessions/s1/approvals/{RID}")
    assert r.url.params["wait"] == sent


@pytest.mark.asyncio
async def test_wait_approval_default_and_bad_id() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await _mk(c).wait_approval(RID)
        assert seen[0].url.params["wait"] == "30"
        for bad in ("agr_x", "agr_" + "G" * 16, "../x", ""):
            with pytest.raises(ValueError):
                await _mk(c).wait_approval(bad)
    assert len(seen) == 1


@pytest.mark.asyncio
async def test_participant_list_decide_mode() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        p = _mk(c)
        await p.approvals()
        await p.approvals("all")
        await p.decide_approval(RID, "approve")
        await p.decide_approval(RID, "deny", reason="no")
        await p.set_approval_mode(LID, "always")
    got = [(r.method, r.url.path, dict(r.url.params), _body(r)) for r in seen]
    assert got == [
        ("GET", "/v1/sessions/s1/approvals", {"state": "pending"}, None),
        ("GET", "/v1/sessions/s1/approvals", {"state": "all"}, None),
        ("POST", f"/v1/sessions/s1/approvals/{RID}/approve", {}, {}),
        ("POST", f"/v1/sessions/s1/approvals/{RID}/deny", {}, {"reason": "no"}),
        ("PUT", f"/v1/sessions/s1/launches/{LID}/approval-mode", {}, {"mode": "always"}),
    ]


@pytest.mark.asyncio
async def test_participant_validation() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        p = _mk(c)
        with pytest.raises(ValueError):
            await p.decide_approval(RID, "maybe")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await p.set_approval_mode(LID, "never")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await p.set_approval_mode("..", "auto")
        with pytest.raises(ValueError):
            await p.approvals("done")
    assert not seen


@pytest.mark.asyncio
async def test_client_calls_use_account_or_explicit_token() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.session_approvals("s1")
        await c.session_approvals("s1", state="all", token="tok")
        await c.decide_approval("s1", RID, "approve", token="tok")
        await c.decide_approval("s1", RID, "deny", reason="r")
        await c.set_approval_mode("s1", LID, "definition", token="tok")
    got = [(r.method, r.url.path, r.headers["authorization"], dict(r.url.params), _body(r))
           for r in seen]
    assert got == [
        ("GET", "/v1/sessions/s1/approvals", "Bearer acct", {"state": "pending"}, None),
        ("GET", "/v1/sessions/s1/approvals", "Bearer tok", {"state": "all"}, None),
        ("POST", f"/v1/sessions/s1/approvals/{RID}/approve", "Bearer tok", {}, {}),
        ("POST", f"/v1/sessions/s1/approvals/{RID}/deny", "Bearer acct", {}, {"reason": "r"}),
        ("PUT", f"/v1/sessions/s1/launches/{LID}/approval-mode", "Bearer tok", {},
         {"mode": "definition"}),
    ]


@pytest.mark.asyncio
async def test_client_validation_and_segments() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        with pytest.raises(ValueError):
            await c.decide_approval("s1", RID, "maybe")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await c.decide_approval("s1", "agr_zz", "approve")
        with pytest.raises(ValueError):
            await c.session_approvals("s1", state="x")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await c.set_approval_mode("s1", LID, "x")  # type: ignore[arg-type]
        for sid in ("", "..", "a/b"):
            with pytest.raises(ValueError):
                await c.session_approvals(sid)
    assert not seen


@pytest.mark.asyncio
async def test_404_raises_never_returns_status() -> None:
    seen: list[httpx.Request] = []
    resp = httpx.Response(404, json={"error": "approval_not_found", "message": "gone"})
    async with _client(seen, response=resp) as c:
        with pytest.raises(SessionWeaveError) as ei:
            await _mk(c).wait_approval(RID, wait=0)
        assert "approval_not_found" in repr(ei.value) or "gone" in str(ei.value)
        with pytest.raises(SessionWeaveError):
            await c.decide_approval("s1", RID, "approve")
        with pytest.raises(SessionWeaveError):
            await _mk(c).request_approval("t", "d")
