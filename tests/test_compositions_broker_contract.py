"""Contract check against the real broker app (skipped when it is not installed).

Starts the broker in open mode with a SQLite store on a free port and calls
every composition method on an unknown composition id. The broker validates the
route and the body keys before it looks the composition up, so a body or path
mismatch surfaces as ``invalid_request`` / a routing 404, while a matching
shape ends in ``composition_not_found``. (Happy paths need a launcher over
WebSocket and are covered by the broker's own suites.)
"""
from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("sessionweave.server")
uvicorn = pytest.importorskip("uvicorn")

from sessionweave_client import SessionWeaveClient, SessionWeaveError  # noqa: E402
from sessionweave_client.client import Participant  # noqa: E402

CID = "cmp_" + "0" * 16
KEY = "lk_" + "d" * 32


@pytest.fixture(scope="module")
def broker_url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    import os

    from sessionweave.server import build_app

    db: Path = tmp_path_factory.mktemp("broker") / "b.db"
    saved = {k: os.environ.get(k) for k in ("SW_PERSISTENCE_DB_PATH", "SW_SESSION_CREATION")}
    os.environ["SW_PERSISTENCE_DB_PATH"] = str(db)
    os.environ["SW_SESSION_CREATION"] = "open"
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(
        build_app(), host="127.0.0.1", port=port, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.1)
    assert server.started
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        t.join(10)
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


async def _expect_not_found(coro: Any) -> None:
    with pytest.raises(SessionWeaveError) as ei:
        await coro
    assert ei.value.code == "composition_not_found", ei.value


@pytest.mark.asyncio
async def test_listing_and_template_shapes(broker_url: str) -> None:
    async with SessionWeaveClient(broker_url) as c:
        out = await c.compositions()
        assert out["compositions"] == []
        t = await c.definition_template("coordinator", workdir="/w")
        assert t["definition"]["kind"] == "observer"
        await c.definition_template("coordinator", workdir="/w", run_as="svc")


@pytest.mark.asyncio
async def test_every_method_matches_the_real_routes_and_bodies(broker_url: str) -> None:
    async with SessionWeaveClient(broker_url) as c:
        p = Participant(c, session_id="s1", participant_id="p1", token="t", role="coordinator")
        calls = [
            c.composition(CID, wait=0, since=0),
            c.composition_report(CID),
            c.close_composition(CID),
            c.close_composition(CID, grace_s=60),
            c.answer_question(CID, "q_1", answer="a", option=0),
            c.extend_composition(CID, 60),
            c.update_composition(CID, goal="g", expected="e", end={"mode": "stays_active"}),
            c.pause_composition(CID),
            c.resume_composition(CID),
            c.stop_member(CID, "L1", reason="r"),
            c.stop_member(CID, "L1"),
            c.restart_member(CID, "L1", task="t"),
            c.restart_member(CID, "L1"),
            c.replace_member(CID, "L1", launcher_key=KEY, profile_id="p", task="t"),
            c.composition_order(CID, kind="redirect", target="team", message="m"),
            c.composition_order(CID, kind="halt", target="L1"),
            p.composition(CID),
            p.deliver_report(CID, partial=True, finish=True),
            p.deliver_report(CID),
            p.ask_operator(CID, "q?", options=["a"], timeout_s=60),
            p.alert_operator(CID, "problem", "x"),
            p.extend(CID, 60),
            p.update_composition(CID, goal="g", expected="e"),
            p.pause(CID),
            p.resume(CID),
            p.stop_member(CID, "L1", reason="r"),
            p.restart_member(CID, "L1", task="t"),
            p.replace_member(CID, "L1", launcher_key=KEY, profile_id="p"),
            p.order(CID, kind="note", target="team", message="m"),
        ]
        for coro in calls:
            await _expect_not_found(coro)


@pytest.mark.asyncio
async def test_negative_control_unknown_body_key_is_caught(broker_url: str) -> None:
    async with SessionWeaveClient(broker_url) as c:
        r = await c._http.post(f"/v1/compositions/{CID}/extend", json={"bogus": 1})
    assert r.status_code == 400 and r.json()["error"]["code"] == "invalid_request"
