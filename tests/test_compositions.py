"""Composition methods, via ``httpx.MockTransport``."""
from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from sessionweave_client import SessionWeaveClient

CID = "cmp_" + "a" * 16
KEY = "lk_" + "b" * 32
BASE = "http://relay.invalid"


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


def _mk(c: SessionWeaveClient) -> Any:
    from sessionweave_client.client import Participant

    return Participant(c, session_id="s1", participant_id="p1", token="ptok", role="coordinator")


@pytest.mark.asyncio
async def test_create_composition_sends_account_token() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.create_composition({"title": "t"})
    r = seen[0]
    assert (r.method, r.url.path) == ("POST", "/v1/compositions")
    assert r.headers["authorization"] == "Bearer acct"
    assert _body(r) == {"definition": {"title": "t"}}


@pytest.mark.asyncio
async def test_create_composition_admin_owner() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        with pytest.raises(ValueError):
            await c.create_composition({}, owner_account_id="a1")
        assert not seen
        await c.create_composition({}, owner_account_id="a1", admin_token="adm")
    assert seen[0].headers["authorization"] == "Bearer adm"
    assert _body(seen[0])["owner_account_id"] == "a1"


@pytest.mark.asyncio
async def test_open_mode_compositions_sends_no_credential() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen, token="acct") as c:
        await c.compositions("ended")
        await c.definition_template("coordinator", workdir="/w", model="m", run_as="svc")
        await c.my_compositions()
    assert "authorization" not in seen[0].headers
    assert (seen[0].url.path, seen[0].url.params["state"]) == ("/v1/compositions", "ended")
    assert "authorization" not in seen[1].headers
    assert seen[1].url.path == "/v1/definition-templates/coordinator"
    assert dict(seen[1].url.params) == {
        "workdir": "/w", "runtime": "claude", "model": "m", "run_as": "svc"}
    assert (seen[2].url.path, seen[2].headers["authorization"]) == (
        "/v1/me/compositions", "Bearer acct")
    assert seen[2].url.params["state"] == "live"


@pytest.mark.asyncio
async def test_composition_token_overrides_account_token() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.composition(CID)
        await c.composition(CID, token="tok", wait=5, since=3)
        await c.composition(CID, wait=0.5)
    assert seen[0].headers["authorization"] == "Bearer acct"
    assert seen[1].headers["authorization"] == "Bearer tok"
    assert dict(seen[1].url.params) == {"wait": "5", "since": "3"}
    assert seen[2].url.params["wait"] == "0.5"
    with pytest.raises(ValueError):
        async with _client([]) as c:
            await c.composition(CID, wait=31)


@pytest.mark.asyncio
async def test_composition_wait_extends_timeout() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.composition(CID, wait=20, since=1)
    assert seen[0].extensions["timeout"]["read"] == 30


@pytest.mark.asyncio
async def test_composition_report_reads_headers() -> None:
    seen: list[httpx.Request] = []
    resp = httpx.Response(
        200, text="# Report\nhé", headers={
            "content-type": "text/markdown; charset=utf-8", "X-Report-Seq": "2",
            "X-Report-Sha256": "ab" * 32, "X-Report-Partial": "true"})
    async with _client(seen, response=resp) as c:
        out = await c.composition_report(CID, token="t")
    assert out == {"text": "# Report\nhé", "content": "# Report\nhé".encode(), "seq": 2,
                   "sha256": "ab" * 32, "partial": True}
    assert seen[0].url.path == f"/v1/compositions/{CID}/report"
    assert seen[0].headers["authorization"] == "Bearer t"


@pytest.mark.asyncio
async def test_close_composition_grace() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.close_composition(CID)
        await c.close_composition(CID, token="t", grace_s=60)
    assert _body(seen[0]) is None and _body(seen[1]) == {"grace_s": 60}
    assert seen[1].headers["authorization"] == "Bearer t"


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["", "cmp_xyz", "../x", CID + "/x", "cmp_" + "A" * 16, "..", "a/b"])
async def test_bad_composition_id_refused_before_request(bad: str) -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        p = _mk(c)
        for coro in (
            c.composition(bad), c.composition_report(bad), c.close_composition(bad),
            c.extend_composition(bad, 60), c.pause_composition(bad), p.composition(bad),
            p.deliver_report(bad), p.pause(bad),
        ):
            with pytest.raises(ValueError):
                await coro
    assert not seen


@pytest.mark.asyncio
async def test_bad_inner_segment_refused() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        for bad in ("..", "a/b", ""):
            with pytest.raises(ValueError):
                await c.stop_member(CID, bad)
            with pytest.raises(ValueError):
                await c.answer_question(CID, bad, answer="x")
        with pytest.raises(ValueError):
            await c.definition_template("..", workdir="/w")
    assert not seen


@pytest.mark.asyncio
async def test_participant_deliver_report_uses_participant_token() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        p = _mk(c)
        await p.deliver_report(CID, partial=True, finish=True)
        await p.deliver_report(CID)
        await p.composition(CID)
    assert seen[0].headers["authorization"] == "Bearer ptok"
    assert (seen[0].method, seen[0].url.path) == ("POST", f"/v1/compositions/{CID}/report")
    assert _body(seen[0]) == {"session_id": "s1", "partial": True, "finish": True}
    assert _body(seen[1]) == {"session_id": "s1", "partial": False, "finish": False}
    assert (seen[2].method, seen[2].url.path) == ("GET", f"/v1/compositions/{CID}")
    assert seen[2].headers["authorization"] == "Bearer ptok"


@pytest.mark.asyncio
async def test_launch_agent_launcher_key() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await _mk(c).launch_agent(task="t", launcher_key=KEY, profile_id="p")
    assert seen[0].url.path == "/v1/sessions/s1/agents"
    assert _body(seen[0]) == {"task": "t", "profile_id": "p", "launcher_key": KEY}


_M = f"/v1/compositions/{CID}"
# (name, kwargs, method, path, body)
_SHARED: list[tuple[str, tuple[Any, ...], dict[str, Any], str, str, Any]] = [
    ("extend", (60,), {}, "POST", f"{_M}/extend", {"add_s": 60}),
    ("pause", (), {}, "POST", f"{_M}/pause", None),
    ("resume", (), {}, "POST", f"{_M}/resume", None),
    ("stop_member", ("L1",), {"reason": "x"}, "POST", f"{_M}/members/L1/stop", {"reason": "x"}),
    ("stop_member", ("L1",), {}, "POST", f"{_M}/members/L1/stop", {}),
    ("restart_member", ("L1",), {"task": "t"}, "POST", f"{_M}/members/L1/restart", {"task": "t"}),
    ("replace_member", ("L1",), {"launcher_key": KEY, "profile_id": "p", "task": "t"},
     "POST", f"{_M}/members/L1/replace",
     {"launcher_key": KEY, "profile_id": "p", "task": "t"}),
    ("replace_member", ("L1",), {"launcher_key": KEY, "profile_id": "p"},
     "POST", f"{_M}/members/L1/replace", {"launcher_key": KEY, "profile_id": "p"}),
]
_CLIENT_NAME = {"extend": "extend_composition", "pause": "pause_composition",
                "resume": "resume_composition"}


@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "args", "kw", "method", "path", "body"), _SHARED)
async def test_intervention_paths_and_bodies(
    name: str, args: tuple[Any, ...], kw: dict[str, Any], method: str, path: str, body: Any
) -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await getattr(c, _CLIENT_NAME.get(name, name))(CID, *args, token="op", **kw)
        await getattr(c, _CLIENT_NAME.get(name, name))(CID, *args, **kw)
        await getattr(_mk(c), name)(CID, *args, **kw)
    assert [r.headers["authorization"] for r in seen] == ["Bearer op", "Bearer acct", "Bearer ptok"]
    for r in seen:
        assert (r.method, r.url.path) == (method, path)
        assert _body(r) == body


@pytest.mark.asyncio
async def test_operator_only_and_coordinator_only_methods() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.answer_question(CID, "q_1", answer="yes", option=0, token="op")
        await c.answer_question(CID, "q_1", option=1)
        await c.update_composition(CID, goal="g", end={"mode": "stays_active"}, token="op")
        await c.composition_order(CID, kind="redirect", target="team", message="m", token="op")
        p = _mk(c)
        await p.order(CID, kind="halt", target="L1")
        await p.update_composition(CID, goal="g2", expected="e")
        await p.ask_operator(CID, "ok?", options=["a", "b"], timeout_s=90)
        await p.ask_operator(CID, "ok?")
        await p.alert_operator(CID, "problem", "boom")
    got = [(r.method, r.url.path, _body(r)) for r in seen]
    assert got == [
        ("POST", f"{_M}/questions/q_1/answer", {"answer": "yes", "option": 0}),
        ("POST", f"{_M}/questions/q_1/answer", {"option": 1}),
        ("PATCH", _M, {"goal": "g", "end": {"mode": "stays_active"}}),
        ("POST", f"{_M}/orders", {"kind": "redirect", "target": "team", "message": "m"}),
        ("POST", f"{_M}/orders", {"kind": "halt", "target": "L1"}),
        ("PATCH", _M, {"goal": "g2", "expected": "e"}),
        ("POST", f"{_M}/questions", {"text": "ok?", "options": ["a", "b"], "timeout_s": 90}),
        ("POST", f"{_M}/questions", {"text": "ok?"}),
        ("POST", f"{_M}/alerts", {"level": "problem", "text": "boom"}),
    ]
    assert seen[0].headers["authorization"] == "Bearer op"
    assert seen[1].headers["authorization"] == "Bearer acct"
    assert all(r.headers["authorization"] == "Bearer ptok" for r in seen[4:])


@pytest.mark.asyncio
async def test_answer_requires_answer_or_option() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        with pytest.raises(ValueError):
            await c.answer_question(CID, "q_1")
    assert not seen


@pytest.mark.asyncio
async def test_error_body_raises_typed_error() -> None:
    from sessionweave_client import SessionWeaveError

    resp = httpx.Response(404, json={"error": {"code": "composition_not_found", "message": "no"}})
    async with _client([], response=resp) as c:
        with pytest.raises(SessionWeaveError) as ei:
            await c.composition(CID)
    assert ei.value.code == "composition_not_found"
