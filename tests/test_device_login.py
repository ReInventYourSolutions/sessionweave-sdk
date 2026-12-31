"""Device login calls, via ``httpx.MockTransport``."""
from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from sessionweave_client import SessionWeaveClient, SessionWeaveError

BASE = "http://relay.invalid"
CODE = "BCDF-GHJK"
SECRET = "swd_secret"


def _client(seen: list[httpx.Request], *, token: str = "acct") -> SessionWeaveClient:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"ok": True})

    return SessionWeaveClient(
        base_url=BASE, account_token=token, transport=httpx.MockTransport(handler)
    )


def _wire(r: httpx.Request) -> tuple[str, str, Any, str | None]:
    body = json.loads(r.content) if r.content else None
    return r.method, str(r.url), body, r.headers.get("authorization")


async def test_start_and_collect_send_no_credential() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        assert await c.start_device_login() == {"ok": True}
        await c.start_device_login(
            label="l", hostname="h", os="linux", runtime="py", account_name="ann"
        )
        assert await c.collect_device_login(SECRET) == {"ok": True}
    assert [_wire(r) for r in seen] == [
        ("POST", f"{BASE}/v1/device-logins", {}, None),
        (
            "POST",
            f"{BASE}/v1/device-logins",
            {"label": "l", "hostname": "h", "os": "linux", "runtime": "py", "account_name": "ann"},
            None,
        ),
        ("POST", f"{BASE}/v1/device-logins/token", {"device_code": SECRET}, None),
    ]


async def test_account_token_calls() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.lookup_device_login(CODE)
        await c.approve_device_login(CODE)
        await c.approve_device_login(CODE, label="box")
        assert await c.deny_device_login(CODE) == {"ok": True}
    root = f"{BASE}/v1/device-logins"
    assert [_wire(r) for r in seen] == [
        ("POST", f"{root}/lookup", {"user_code": CODE}, "Bearer acct"),
        ("POST", f"{root}/approve", {"user_code": CODE}, "Bearer acct"),
        ("POST", f"{root}/approve", {"user_code": CODE, "label": "box"}, "Bearer acct"),
        ("POST", f"{root}/deny", {"user_code": CODE}, "Bearer acct"),
    ]


async def test_admin_calls() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen) as c:
        await c.admin_device_logins("adm")
        await c.admin_approve_device_login("adm", CODE, "acc_1")
        await c.admin_approve_device_login("adm", CODE, "acc_1", label="box")
        await c.admin_deny_device_login("adm", CODE)
    root = f"{BASE}/v1/device-logins"
    body = {"user_code": CODE, "account_id": "acc_1"}
    assert [_wire(r) for r in seen] == [
        ("GET", root, None, "Bearer adm"),
        ("POST", f"{root}/approve", body, "Bearer adm"),
        ("POST", f"{root}/approve", {**body, "label": "box"}, "Bearer adm"),
        ("POST", f"{root}/deny", {"user_code": CODE}, "Bearer adm"),
    ]


async def test_account_calls_need_a_token() -> None:
    seen: list[httpx.Request] = []
    async with _client(seen, token="") as c:
        for call in (c.lookup_device_login, c.approve_device_login, c.deny_device_login):
            with pytest.raises(ValueError, match="account_token"):
                await call(CODE)
    assert seen == []


async def test_broker_error_keeps_its_code() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        error = {"code": "device_login_limit", "message": "too many"}
        return httpx.Response(429, json={"error": error})

    async with SessionWeaveClient(BASE, transport=httpx.MockTransport(handler)) as c:
        with pytest.raises(SessionWeaveError) as exc:
            await c.start_device_login()
    assert (exc.value.code, exc.value.status) == ("device_login_limit", 429)
