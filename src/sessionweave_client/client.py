"""Async REST + WS client for the SessionWeave relay."""
from __future__ import annotations

import json
import os
import re
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from typing import Any, Literal
from urllib.parse import parse_qs, quote, urlparse, urlunparse

import httpx
import websockets

from sessionweave_client.errors import SessionWeaveError, from_response
from sessionweave_client.saved_config import load_saved_config, same_broker
from sessionweave_client.types import (
    DeliveryMode,
    DispatchMode,
    Event,
    OrderKind,
    ResponseStatus,
    SessionInfo,
    WaitForEventResult,
)

DEFAULT_BASE_URL = "https://broker.sessionweave.com"


def _ws_base(http_base: str) -> str:
    parsed = urlparse(http_base)
    scheme = "wss" if parsed.scheme == "https" else "ws"
    return urlunparse((scheme, parsed.netloc, "", "", "", ""))


def _raise_for_status(r: httpx.Response) -> None:
    if r.is_success:
        return
    body: dict[str, Any] | None
    try:
        body = r.json()
    except ValueError:
        body = None
    raise from_response(r.status_code, body)


def _add_networks(
    body: dict[str, Any], network_policy: str | None, approved_networks: list[str] | None
) -> None:
    if network_policy is not None:
        body["network_policy"] = network_policy
    if approved_networks is not None:
        body["approved_networks"] = approved_networks


def _seg(x: str) -> str:
    """Percent-encode one caller-supplied URL path segment.

    httpx collapses dot segments (``..``), which would turn e.g.
    ``remove_my_definition(key, "..")`` into ``DELETE .../launchers/<key>``.
    So empty, dots-only and ``/``-containing values raise before any request.
    """
    if not isinstance(x, str) or not x or set(x) == {"."} or "/" in x:
        raise ValueError(f"invalid path segment {x!r}: must be non-empty, not only dots, no '/'")
    return quote(x, safe="")


def _lk_path(base: str, *segments: str) -> str:
    return "/".join([base, *(_seg(x) for x in segments)])


def _browse_params(
    path: str | None, cursor: str | None, limit: int | None, hidden: bool
) -> dict[str, Any]:
    params: dict[str, Any] = {}
    if path is not None:
        params["path"] = path
    if cursor is not None:
        params["cursor"] = cursor
    if limit is not None:
        params["limit"] = limit
    if hidden:
        params["hidden"] = "1"
    return params


def _definition_id(definition: dict[str, Any]) -> str:
    did = definition.get("id")
    if not isinstance(did, str) or not did.strip():
        raise ValueError("definition must have a non-empty string 'id'")
    return did


def _process_params(
    cursor: int | str | None, limit: int | None, query: str | None
) -> dict[str, Any]:
    params: dict[str, Any] = {}
    if cursor is not None:
        if isinstance(cursor, str):
            if not (cursor.isascii() and cursor.isdigit()):
                raise ValueError("cursor must be an int or a digit string")
        elif isinstance(cursor, bool) or cursor < 0:
            raise ValueError("cursor must be an int or a digit string")
        params["cursor"] = str(cursor)
    if limit is not None:
        params["limit"] = limit
    if query is not None:
        params["q"] = query
    return params


def _acct_tok_networks(account_id: str, token_id: str) -> str:
    return f"/v1/accounts/{_seg(account_id)}/tokens/{_seg(token_id)}/networks"


def _events_query(
    after: int, limit: int | None, wait: float | None
) -> tuple[dict[str, Any], httpx.Timeout | None]:
    params: dict[str, Any] = {"after": after}
    if limit is not None:
        params["limit"] = limit
    timeout = None
    if wait is not None:
        params["wait"] = wait
        timeout = httpx.Timeout(timeout=float(wait) + 10.0, connect=10.0)
    return params, timeout


def _bearer(token: str) -> dict[str, str]:
    return {"authorization": f"Bearer {token}"}


def _saved_token(base_url: str) -> str | None:
    """The saved token, only if it was saved for the broker at ``base_url``."""
    saved = load_saved_config()
    if saved is None or not same_broker(base_url, saved.broker_url):
        return None
    return saved.account_token


def _json_or_none(r: httpx.Response) -> Any:
    """Parsed JSON body, or ``None`` for an empty (204) response."""
    return None if r.status_code == 204 or not r.content else r.json()

_COMPOSITION_ID = re.compile(r"^cmp_[0-9a-f]{16}$")
CompositionOrderKind = Literal["note", "redirect", "halt", "continue"]
_Call = tuple[str, str, "dict[str, Any] | None"]


def _cmp(composition_id: str) -> str:
    """A composition id as a URL path segment; ``ValueError`` if malformed."""
    if not isinstance(composition_id, str) or not _COMPOSITION_ID.fullmatch(composition_id):
        raise ValueError("composition_id must look like cmp_ followed by 16 hex characters")
    return composition_id


def _cpath(composition_id: str, *segments: str) -> str:
    return _lk_path(f"/v1/compositions/{_cmp(composition_id)}", *segments)


def _wait_param(wait: float | None) -> str | None:
    if wait is None:
        return None
    if isinstance(wait, bool) or not 0 <= wait <= 30:
        raise ValueError("wait must be a number of seconds from 0 to 30")
    return f"{wait:.3f}".rstrip("0").rstrip(".")


def _clean(**kw: Any) -> dict[str, Any]:
    return {k: v for k, v in kw.items() if v is not None}


def _answer_call(cid: str, question_id: str, answer: str | None, option: int | None) -> _Call:
    if answer is None and option is None:
        raise ValueError("answer_question needs answer= or option=")
    return "POST", _cpath(cid, "questions", question_id, "answer"), _clean(
        answer=answer, option=option
    )


def _extend_call(cid: str, add_s: int) -> _Call:
    return "POST", _cpath(cid, "extend"), {"add_s": add_s}


def _update_call(cid: str, changes: dict[str, Any]) -> _Call:
    return "PATCH", _cpath(cid), changes


def _pause_call(cid: str, verb: str) -> _Call:
    return "POST", _cpath(cid, verb), None


def _stop_call(cid: str, launch_id: str, reason: str | None) -> _Call:
    return "POST", _cpath(cid, "members", launch_id, "stop"), _clean(reason=reason)


def _restart_call(cid: str, launch_id: str, task: str | None) -> _Call:
    return "POST", _cpath(cid, "members", launch_id, "restart"), _clean(task=task)


def _replace_call(
    cid: str, launch_id: str, launcher_key: str, profile_id: str, task: str | None
) -> _Call:
    return "POST", _cpath(cid, "members", launch_id, "replace"), _clean(
        launcher_key=launcher_key, profile_id=profile_id, task=task
    )


def _order_call(
    cid: str, kind: CompositionOrderKind, target: str, message: str | None
) -> _Call:
    return "POST", _cpath(cid, "orders"), _clean(kind=kind, target=target, message=message)


_APPROVAL_ID = re.compile(r"^agr_[0-9a-f]{16}$")
ApprovalDecision = Literal["approve", "deny"]
ApprovalMode = Literal["definition", "auto", "always"]
ApprovalState = Literal["pending", "all"]


def _agr(request_id: str) -> str:
    """An approval request id as a URL path segment; ``ValueError`` if malformed."""
    if not isinstance(request_id, str) or not _APPROVAL_ID.fullmatch(request_id):
        raise ValueError("request_id must look like agr_ followed by 16 hex characters")
    return request_id


def _choice(name: str, value: str, allowed: tuple[str, ...]) -> str:
    if not isinstance(value, str) or value not in allowed:
        raise ValueError(f"{name} must be one of {', '.join(allowed)}")
    return value


def _apath(session_id: str, *segments: str) -> str:
    return _lk_path(f"/v1/sessions/{_seg(session_id)}/approvals", *segments)


def _approval_list_call(session_id: str, state: str) -> tuple[_Call, dict[str, Any]]:
    _choice("state", state, ("pending", "all"))
    return ("GET", _apath(session_id), None), {"state": state}


def _approval_decide_call(
    session_id: str, request_id: str, decision: str, reason: str | None
) -> _Call:
    _choice("decision", decision, ("approve", "deny"))
    return "POST", _apath(session_id, _agr(request_id), decision), _clean(reason=reason)


def _approval_mode_call(session_id: str, launch_id: str, mode: str) -> _Call:
    _choice("mode", mode, ("definition", "auto", "always"))
    path = _lk_path(f"/v1/sessions/{_seg(session_id)}/launches", launch_id, "approval-mode")
    return "PUT", path, {"mode": mode}


_RSID = re.compile(r"^rs-[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$")
RemoteDecision = Literal["allow", "deny"]


def _rs(rsid: str) -> str:
    """A remote session ID (``rs-<name>``, lower case); ``ValueError`` if malformed."""
    if not isinstance(rsid, str) or not _RSID.fullmatch(rsid):
        raise ValueError(
            "rsid must look like rs-<name>: lower-case a-z, 0-9 and -, at most 35 characters"
        )
    return rsid


def _rs_path(rsid: str, *segments: str) -> str:
    return _lk_path(f"/v1/remote-sessions/{_rs(rsid)}", *segments)


def _nonempty(name: str, value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be non-empty text")
    return value


def _parse_invite(link: str) -> tuple[str, str, str, str]:
    """Extract ``(session_id, join_token)`` from an invite link.

    Returns ``(session_id, join_token, http_scheme, netloc)`` where
    ``http_scheme`` is ``http`` for ``swv``/``http`` and ``https`` for
    ``swvs``/``https``. Accepts ``swv://host/<sid>?jt=<jt>``, ``swvs://...`` and the HTTP(S)
    form ``https://host/invite/<sid>?jt=<jt>``. Surrounding whitespace
    is ignored. Raises ``ValueError`` when the link is malformed.
    """
    parsed = urlparse(link.strip())
    if parsed.scheme not in ("swv", "swvs", "http", "https"):
        raise ValueError(f"unsupported invite link scheme: {parsed.scheme!r}")
    segments = [seg for seg in parsed.path.split("/") if seg]
    if parsed.scheme in ("http", "https"):
        if len(segments) != 2 or segments[0] != "invite":
            raise ValueError("invite URL must look like /invite/<session_id>?jt=<token>")
        sid = segments[1]
    else:
        if len(segments) != 1:
            raise ValueError("invite link must look like swv://host/<session_id>?jt=<token>")
        sid = segments[0]
    jts = parse_qs(parsed.query).get("jt", [])
    if not jts or not jts[0]:
        raise ValueError("invite link is missing its join token (jt)")
    scheme = "https" if parsed.scheme in ("swvs", "https") else "http"
    return sid, jts[0], scheme, parsed.netloc.lower()


class Participant:
    """A bound participant handle.

    Wraps one ``(session_id, participant_token)`` pair and exposes the
    operations the relay supports for an authenticated participant. The
    client stays open as long as the underlying ``SessionWeaveClient``
    does — typically the whole lifetime of a worker process.

    Authentication: ``token`` is the secret ``participant_token`` returned
    at join time (distinct from ``participant_id``) and is sent as
    ``Authorization: Bearer <token>`` on every REST call, and as
    ``?token=<token>`` on the WS upgrade
    (browsers can't set custom headers on a WebSocket handshake).
    """

    __slots__ = (
        "_owner",
        "_role",
        "participant_id",
        "relay_epoch",
        "session_id",
        "token",
    )

    def __init__(
        self,
        owner: SessionWeaveClient,
        *,
        session_id: str,
        participant_id: str,
        token: str,
        role: str | None,
        relay_epoch: int = 0,
    ) -> None:
        self._owner = owner
        self.session_id = session_id
        self.participant_id = participant_id
        self.token = token
        self._role = role
        # Per-process startup epoch the relay returned at join time.
        # On a future ``session_resume`` (or any subsequent ``GET
        # /v1/info``) a different value means the relay has restarted
        # — the participant should treat any in-memory cursor
        # (``last_acked_seq``, buffered events) as invalid. Requires
        # relay >= 0.15.0; older relays return 0 so consumers can
        # default-check.
        self.relay_epoch = relay_epoch

    @property
    def role(self) -> str | None:
        return self._role

    @property
    def _auth(self) -> dict[str, str]:
        return {"authorization": f"Bearer {self.token}"}

    async def list_participants(self) -> list[dict[str, Any]]:
        r = await self._owner._http.get(
            f"/v1/sessions/{_seg(self.session_id)}/participants", headers=self._auth
        )
        _raise_for_status(r)
        return list(r.json()["roster"])

    async def update_self(
        self,
        *,
        role: str | None = None,
        objective: str | None = None,
        capabilities: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if role is not None:
            body["role"] = role
        if objective is not None:
            body["objective"] = objective
        if capabilities is not None:
            body["capabilities"] = capabilities
        if metadata is not None:
            body["metadata"] = metadata
        r = await self._owner._http.patch(
            f"/v1/sessions/{_seg(self.session_id)}/participants/me",
            headers=self._auth,
            json=body,
        )
        _raise_for_status(r)
        return dict(r.json())

    async def send(
        self,
        *,
        payload: dict[str, Any],
        dispatch: DispatchMode = "specific",
        target: dict[str, Any] | None = None,
        timeout_seconds: int | None = None,
        command_id: str | None = None,
    ) -> dict[str, Any]:
        """Dispatch a command.

        Pass ``command_id`` (a caller-generated stable string, typically
        ``uuid.uuid4().hex``) to make retries idempotent: a second
        ``send`` with the same id returns the original dispatch's
        response without creating a duplicate event or tracker.
        Available on relay 0.16.0+.
        """
        body: dict[str, Any] = {
            "dispatch": dispatch,
            "target": target or {},
            "payload": payload,
        }
        if timeout_seconds is not None:
            body["timeout_seconds"] = timeout_seconds
        if command_id is not None:
            body["command_id"] = command_id
        r = await self._owner._http.post(
            f"/v1/sessions/{_seg(self.session_id)}/commands",
            headers=self._auth,
            json=body,
        )
        _raise_for_status(r)
        return dict(r.json())

    async def respond(
        self,
        command_id: str,
        *,
        payload: dict[str, Any],
        status: ResponseStatus = "ok",
    ) -> None:
        r = await self._owner._http.post(
            f"/v1/sessions/{_seg(self.session_id)}/commands/{_seg(command_id)}/responses",
            headers=self._auth,
            json={"status": status, "payload": payload},
        )
        _raise_for_status(r)

    async def reply_to_note(
        self,
        note_id: str,
        message: str,
        *,
        outcome: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Reply in a supervisor note's thread (participant token).

        ``outcome`` is optional structured result, mainly for ``undo`` orders:
        ``{"status": "done"|"partial"|"impossible", "undone": [str],
        "not_reversible": [str]}``; ``message`` stays required.

        Raises ``NoteNotFoundError`` for an unknown ``note_id`` and
        ``PermissionDeniedError`` if the note was addressed to someone else.
        """
        note = _seg(note_id)
        body: dict[str, Any] = {"message": message}
        if outcome is not None:
            body["outcome"] = outcome
        r = await self._owner._http.post(
            f"/v1/sessions/{_seg(self.session_id)}/supervisor/notes/{note}/replies",
            headers=self._auth,
            json=body,
        )
        _raise_for_status(r)
        return dict(r.json())

    async def drain_inbox(self) -> list[Event]:
        """Pop and return any buffered events for this participant.

        REST clients are pull-mode by definition; this is the canonical
        way to consume events without keeping a WS open. Calling this
        while a WS is also subscribed is fine but produces duplicates
        — pick one or the other for a given client.
        """
        r = await self._owner._http.post(
            f"/v1/sessions/{_seg(self.session_id)}/participants/me/inbox/drain",
            headers=self._auth,
        )
        _raise_for_status(r)
        return [Event(name=m["name"], payload=m["payload"]) for m in r.json()["messages"]]

    async def wait_for_event(
        self,
        *,
        names: list[str] | None = None,
        timeout_seconds: float = 60.0,
    ) -> WaitForEventResult:
        """Long-poll for events on this participant's inbox.

        Pull-mode primitive. Blocks server-side until at least one event
        matching the optional ``names`` filter arrives in the buffer, or
        the ``timeout_seconds`` budget elapses. Non-matching events are
        re-buffered and remain visible to subsequent ``drain_inbox`` or
        ``wait_for_event`` calls.

        Token cost on the caller side is zero while the relay is
        blocked — no inferences happen until the call returns.

        The HTTP read timeout for *this call* is automatically extended
        to ``timeout_seconds + 10`` so the connection survives the
        full server-side budget. Without this override, the client's
        per-client ``httpx`` default (typically 5-30 s) would close the
        socket before the relay finishes waiting; the relay's
        ``0.17.3+`` disconnect-cancellation path then voids the wait
        and the next call proceeds cleanly — but every aborted call
        still produces an ``httpx.ReadTimeout`` you'd otherwise have
        to retry by hand. The per-call extension makes the long-poll
        feel like a real long-poll.

        Raises:
            InvalidDeliveryModeError: caller is not in pull mode.
            WaitAlreadyInFlightError: another wait is already running for
                this participant.
            ParticipantEvictedError: the participant was removed from
                the session while waiting.
            TooManyWaitsError: per-session concurrent-wait cap reached.
        """
        body: dict[str, Any] = {"timeout_seconds": timeout_seconds}
        if names is not None:
            body["names"] = names
        # Per-call read timeout = server-side budget + 10 s slack so the
        # HTTP connection outlives the relay's own deadline. See the
        # docstring above for the failure mode this avoids.
        per_call_timeout = httpx.Timeout(
            timeout=float(timeout_seconds) + 10.0,
            connect=10.0,
        )
        r = await self._owner._http.post(
            f"/v1/sessions/{_seg(self.session_id)}/participants/me/inbox/wait",
            headers=self._auth,
            json=body,
            timeout=per_call_timeout,
        )
        _raise_for_status(r)
        data = r.json()
        return WaitForEventResult(
            messages=[Event(name=m["name"], payload=m["payload"]) for m in data["messages"]],
            timed_out=bool(data["timed_out"]),
        )

    async def discover_agents(
        self,
        domain: str,
        *,
        role: str | None = None,
        capability: str | None = None,
    ) -> dict[str, Any]:
        """List the launchable agent profiles in ``domain``.

        Only the session's coordinator may call this through a participant (the
        REST route also accepts the creator, owning-account or admin token).
        Optionally filter by ``role`` and ``capability``. Each item carries
        ``owner`` (the launcher owner's account name, None in open mode) and
        ``own`` (the session owner's own launcher); own launchers come first —
        prefer them. Raises a ``SessionWeaveError`` (``permission_denied``)
        for a participant that is not the coordinator.
        """
        params = {"session_id": self.session_id, "domain": domain}
        if role is not None:
            params["role"] = role
        if capability is not None:
            params["capability"] = capability
        r = await self._owner._http.get("/v1/agents", params=params, headers=self._auth)
        _raise_for_status(r)
        return dict(r.json())

    async def list_domains(self) -> dict[str, Any]:
        """List the domains that have launchable agents (the session's
        coordinator; the REST route also accepts the creator/admin credential)."""
        r = await self._owner._http.get(
            "/v1/agents/domains", params={"session_id": self.session_id}, headers=self._auth
        )
        _raise_for_status(r)
        return dict(r.json())

    async def launch_agent(
        self,
        *,
        task: str,
        launcher_id: str | None = None,
        profile_id: str | None = None,
        domain: str | None = None,
        role: str | None = None,
        launcher_key: str | None = None,
    ) -> dict[str, Any]:
        """Ask a launcher to start an agent for ``task`` (the session's
        coordinator; the REST route also accepts the creator/admin credential).

        Select either ``launcher_id`` + ``profile_id``, ``launcher_key`` +
        ``profile_id`` (a machine's stable key, broker 0.38.0+) or ``domain`` + ``role``.
        Returns ``{launch_id, status, launcher_id, machine, owner, own}``. The
        agent joins by itself (``participant.joined``) and, when the task is
        done, sends its result to the coordinator as a command
        (``command.received``); read the launch with ``launch_status``.
        """
        body: dict[str, Any] = {"task": task}
        for key, val in (
            ("launcher_id", launcher_id),
            ("profile_id", profile_id),
            ("domain", domain),
            ("role", role),
            ("launcher_key", launcher_key),
        ):
            if val is not None:
                body[key] = val
        r = await self._owner._http.post(
            f"/v1/sessions/{_seg(self.session_id)}/agents", json=body, headers=self._auth
        )
        _raise_for_status(r)
        return dict(r.json())

    async def launch_status(self, launch_id: str) -> dict[str, Any]:
        """Status of one launch: pending, started, joined, failed (``error``,
        and ``message`` when the launcher explained it, e.g.
        ``runtime_unavailable``) or stopped (``reason``, e.g. ``session_cold``
        or ``runtime_failed``), with launcher_id, machine, owner and own."""
        r = await self._owner._http.get(
            f"/v1/sessions/{_seg(self.session_id)}/agents/{_seg(launch_id)}",
            headers=self._auth,
        )
        _raise_for_status(r)
        return dict(r.json())

    async def _cmp_call(
        self, call: _Call, *, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        method, path, body = call
        r = await self._owner._http.request(
            method, path, headers=self._auth, json=body, params=params
        )
        _raise_for_status(r)
        return dict(r.json())

    async def composition(self, composition_id: str) -> dict[str, Any]:
        """The composition this (coordinator) participant belongs to, with
        its participant token (broker 0.38.0+)."""
        return await self._cmp_call(("GET", _cpath(composition_id), None))

    async def deliver_report(
        self, composition_id: str, *, partial: bool = False, finish: bool = False
    ) -> dict[str, Any]:
        """Tell the broker the report file is ready (coordinator only).
        ``partial=True`` marks it incomplete; ``finish=True`` ends the
        composition ``completed`` in either end mode. Returns
        ``{state, report}``."""
        return await self._cmp_call((
            "POST", _cpath(composition_id, "report"),
            {"session_id": self.session_id, "partial": partial, "finish": finish},
        ))

    async def ask_operator(
        self, composition_id: str, text: str, *,
        options: list[str] | None = None, timeout_s: int | None = None,
    ) -> dict[str, Any]:
        """Ask the operator a question; the answer arrives as a
        ``composition.answer`` event. Returns ``{question_id, expires_at}``."""
        return await self._cmp_call((
            "POST", _cpath(composition_id, "questions"),
            _clean(text=text, options=options, timeout_s=timeout_s),
        ))

    async def alert_operator(self, composition_id: str, level: str, text: str) -> dict[str, Any]:
        """Raise an alert for the operator. Returns ``{alert_id}``."""
        return await self._cmp_call((
            "POST", _cpath(composition_id, "alerts"), {"level": level, "text": text},
        ))

    async def extend(self, composition_id: str, add_s: int) -> dict[str, Any]:
        """Extend the time limit by ``add_s`` seconds (60..3600, bounded)."""
        return await self._cmp_call(_extend_call(composition_id, add_s))

    async def update_composition(self, composition_id: str, **changes: Any) -> dict[str, Any]:
        """Change ``goal`` and/or ``expected`` (the coordinator may not touch ``end``)."""
        return await self._cmp_call(_update_call(composition_id, changes))

    async def pause(self, composition_id: str) -> dict[str, Any]:
        return await self._cmp_call(_pause_call(composition_id, "pause"))

    async def resume(self, composition_id: str) -> dict[str, Any]:
        return await self._cmp_call(_pause_call(composition_id, "resume"))

    async def stop_member(
        self, composition_id: str, launch_id: str, *, reason: str | None = None
    ) -> dict[str, Any]:
        return await self._cmp_call(_stop_call(composition_id, launch_id, reason))

    async def restart_member(
        self, composition_id: str, launch_id: str, *, task: str | None = None
    ) -> dict[str, Any]:
        return await self._cmp_call(_restart_call(composition_id, launch_id, task))

    async def replace_member(
        self, composition_id: str, launch_id: str, *,
        launcher_key: str, profile_id: str, task: str | None = None,
    ) -> dict[str, Any]:
        return await self._cmp_call(
            _replace_call(composition_id, launch_id, launcher_key, profile_id, task)
        )

    async def order(
        self, composition_id: str, *, kind: CompositionOrderKind, target: str,
        message: str | None = None,
    ) -> dict[str, Any]:
        """Order a member (``target``: launch id, participant id or ``"team"``)."""
        return await self._cmp_call(_order_call(composition_id, kind, target, message))

    async def request_approval(self, type: str, description: str) -> dict[str, Any]:
        """Ask the broker for approval before an operation (launched agents
        only). Cooperative: nothing is intercepted. Returns the request
        object; only ``status == "approved"`` means go ahead."""
        return await self._cmp_call(
            ("POST", _apath(self.session_id), {"type": type, "description": description})
        )

    async def wait_approval(self, request_id: str, *, wait: float = 30) -> dict[str, Any]:
        """Long-poll one request (``wait`` seconds, clamped to 0..30) until it
        is no longer ``pending``. Returns the request object."""
        w = min(30.0, max(0.0, float(wait)))
        r = await self._owner._http.request(
            "GET", _apath(self.session_id, _agr(request_id)), headers=self._auth,
            params={"wait": f"{w:.3f}".rstrip("0").rstrip(".")},
            timeout=httpx.Timeout(w + 10.0, connect=10.0),
        )
        _raise_for_status(r)
        return dict(r.json())

    async def approvals(self, state: str = "pending") -> dict[str, Any]:
        """List requests and agents (``state``: ``pending`` or ``all``).
        Deciders only. Returns ``{requests, agents}``."""
        call, params = _approval_list_call(self.session_id, state)
        return await self._cmp_call(call, params=params)

    async def decide_approval(
        self, request_id: str, decision: ApprovalDecision, *, reason: str | None = None
    ) -> dict[str, Any]:
        """Approve or deny a request (deciders only, e.g. an opted-in coordinator)."""
        return await self._cmp_call(
            _approval_decide_call(self.session_id, request_id, decision, reason)
        )

    async def set_approval_mode(self, launch_id: str, mode: ApprovalMode) -> dict[str, Any]:
        """Set a launched agent's approval mode override (coordinator rules apply)."""
        return await self._cmp_call(_approval_mode_call(self.session_id, launch_id, mode))

    async def leave(self, *, feedback: dict[str, Any] | None = None) -> None:
        """Leave the session, optionally attaching exit ``feedback``.

        Skill v0.11.0+ makes ``feedback`` part of the standard close-out
        flow. The relay propagates it on the ``participant.left`` event
        broadcast to remaining participants — host drivers can collect
        per-worker exit reports without instrumenting the workers
        themselves. ``feedback`` is a free-form JSON object; the
        relay enforces a 4 KiB cap. The skill's recommended shape is
        ``{"summary": "...", "rating": 1..5, "issues": [...], "metrics": {...}}``.
        """
        request = self._owner._http.build_request(
            "DELETE",
            f"/v1/sessions/{_seg(self.session_id)}/participants/me",
            headers=self._auth,
            json={"feedback": feedback} if feedback is not None else None,
        )
        r = await self._owner._http.send(request)
        _raise_for_status(r)

    @asynccontextmanager
    async def events(self) -> AsyncIterator[AsyncIterator[Event]]:
        """Live event stream over the WebSocket events endpoint.

        Usage:

            async with me.events() as stream:
                async for evt in stream:
                    if evt.name == "command.received":
                        await me.respond(evt.payload["command_id"], payload={"a": "..."})

        The relay drains any pending buffered events at attach-time and
        forwards them over the socket before the live stream begins, so
        a fresh connection doesn't need a separate REST drain to seed
        itself. On disconnect (your context exit, or peer-side close)
        any in-flight events the relay had handed to the WS subscriber
        but couldn't deliver are pushed back to the per-participant
        buffer — call ``drain_inbox`` on reconnect to recover them.

        IMPORTANT: don't block the asyncio loop while this context is
        open. A synchronous ``subprocess.run`` or other >10s blocking
        call inside ``async with me.events():`` starves the websockets
        ping/pong handler, the relay closes the connection, and the
        stream raises ``StopAsyncIteration`` after the next ``__anext__``.
        Wrap blocking work with ``await asyncio.to_thread(...)`` so the
        loop keeps servicing the WS.
        """
        ws_base = _ws_base(self._owner.base_url)
        url = (
            f"{ws_base}/v1/sessions/{_seg(self.session_id)}/participants/me/events"
            f"?token={self.token}"
        )
        connect = self._owner._ws_connect or websockets.connect
        async with connect(url) as ws:
            async def _iter() -> AsyncIterator[Event]:
                try:
                    while True:
                        raw = await ws.recv()
                        msg = json.loads(raw)
                        yield Event(name=msg["name"], payload=msg["payload"])
                except websockets.exceptions.ConnectionClosed:
                    return

            yield _iter()


class SessionWeaveClient:
    """Top-level handle. Holds the underlying httpx client.

    Use as an async context manager so the connection pool closes
    deterministically:

        async with SessionWeaveClient() as client:
            session = await client.create_session(purpose={"kind": "demo"})
            me = await client.join(
                session["session_id"], join_token=session["join_token"], role="worker",
            )
            ...

    For one-off scripts, ``SessionWeaveClient()`` followed by
    ``await client.aclose()`` is equivalent.
    """

    __slots__ = ("_account_token", "_http", "_ws_connect", "base_url")

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        *,
        timeout: float | httpx.Timeout = 30.0,
        account_token: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        ws_connect: Callable[[str], Any] | None = None,
    ) -> None:
        """``account_token`` identifies the owning account. It is sent only by
        ``create_session`` and the account's own methods - never on join or
        participant calls. Without it, ``SW_ACCOUNT_TOKEN`` is used, else the token
        this machine saved (``~/.sessionweave/remote/config.json``), and that one
        only if ``base_url`` is the broker it was saved for. An explicit value,
        ``""`` included, never reads the file.

        ``transport`` replaces the httpx transport (e.g. one that pins or
        vets resolved addresses) and ``ws_connect(url)`` replaces
        ``websockets.connect`` for ``Participant.events()``; both default to
        the stock behaviour."""
        self.base_url = base_url.rstrip("/")
        raw = account_token
        if raw is None:
            raw = os.environ.get("SW_ACCOUNT_TOKEN", "").strip() or _saved_token(self.base_url)
        self._account_token = (raw or "").strip() or None
        self._http = httpx.AsyncClient(
            base_url=self.base_url, timeout=timeout, transport=transport
        )
        self._ws_connect = ws_connect

    @classmethod
    def from_saved(cls, **kwargs: Any) -> SessionWeaveClient:
        """A client for this machine's broker: ``SW_URL``, else the saved one, else
        the default. Takes the constructor's keyword arguments, and picks the
        account token by the constructor's rule."""
        url = os.environ.get("SW_URL", "").strip()
        if not url:
            saved = load_saved_config()
            url = saved.broker_url if saved else DEFAULT_BASE_URL
        return cls(url.rstrip("/").removesuffix("/mcp"), **kwargs)

    async def __aenter__(self) -> SessionWeaveClient:
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def info(self) -> dict[str, Any]:
        r = await self._http.get("/v1/info")
        _raise_for_status(r)
        return dict(r.json())

    async def create_session(
        self,
        *,
        purpose: dict[str, Any] | None = None,
        config: dict[str, int] | None = None,
        persistence: dict[str, Any] | None = None,
        creator_id: str | None = None,
        owner_account_id: str | None = None,
        admin_token: str | None = None,
    ) -> dict[str, Any]:
        """Create a new session.

        With an ``account_token`` configured it is sent as the Bearer and the
        session is owned by that account. ``owner_account_id`` creates the
        session on behalf of an account and requires ``admin_token`` (the
        relay operator token), which is then the Bearer instead of the
        account token; without it ``ValueError`` is raised before any request.

        ``persistence`` (relay 0.16.0+, opt-in) is a dict ``{mode, ttl_seconds?}``:

        - ``{"mode": "ttl", "ttl_seconds": <int>}`` keeps the session's full
          state on disk for at most ``ttl_seconds`` of inactivity, then
          purges automatically.
        - ``{"mode": "until_deleted"}`` keeps it until the host explicitly
          deletes (bounded by a relay-wide safety cap, default 90 days).

        When ``persistence`` is None (the default) the relay holds the
        session only in RAM — **Zero Data Retention** by design. The
        relay never writes a session's contents to disk in that case.

        ``creator_id`` (relay 0.17.0+) is an optional opaque handle
        identifying the creator (e.g. a cockpit user_id). If you pass
        one, the relay echoes it back verbatim in the response; if you
        don't, the relay mints a uuid4 so the response always has one.
        Use it on the client side to display "created by X" without
        exposing the creator_token. Not persisted on the relay yet —
        relay-side enforcement (creator-only ops bound to a user
        identity) is a future change once relay auth lands.

        The response is returned unchanged and carries one-time
        credentials (store them; the relay never returns them again):
        ``creator_token`` (delete the session, update its purpose, mint
        join / supervisor tokens), ``supervisor_token`` (+
        ``supervisor_token_id``; read-only oversight and the firehose),
        and a first ``join_token`` (valid 15 minutes, multi-use) with
        its ready-made ``invite_url`` / ``invite_link``. Hand the join
        token (or the link) to participants and call ``join()`` /
        ``join_link()``. A relay operator's ``SW_ADMIN_TOKEN`` is
        accepted wherever a creator token is.
        """
        if owner_account_id is not None and not admin_token:
            raise ValueError("owner_account_id requires admin_token")
        body: dict[str, Any] = {}
        if purpose is not None:
            body["purpose"] = purpose
        if config is not None:
            body["config"] = config
        if persistence is not None:
            body["persistence"] = persistence
        if creator_id is not None:
            body["creator_id"] = creator_id
        if owner_account_id is not None:
            body["owner_account_id"] = owner_account_id
        token = admin_token or self._account_token
        headers = _bearer(token) if token else None
        r = await self._http.post("/v1/sessions", json=body, headers=headers)
        _raise_for_status(r)
        return dict(r.json())

    def _account_auth(self) -> dict[str, str]:
        if not self._account_token:
            raise ValueError(
                "account_token is not set (pass account_token= or set SW_ACCOUNT_TOKEN; "
                "a token saved on this machine is used only for the broker it was saved for)"
            )
        return _bearer(self._account_token)

    async def me(self) -> dict[str, Any]:
        """The account the configured account token belongs to."""
        r = await self._http.get("/v1/me", headers=self._account_auth())
        _raise_for_status(r)
        return dict(r.json())

    async def my_tokens(self) -> dict[str, Any]:
        """List the account's tokens: ``{"tokens": [...]}``."""
        r = await self._http.get("/v1/me/tokens", headers=self._account_auth())
        _raise_for_status(r)
        return dict(r.json())

    async def create_my_token(
        self,
        label: str,
        *,
        expires_at: str | None = None,
        network_policy: str | None = None,
        approved_networks: list[str] | None = None,
        remote_owner: bool = False,
    ) -> dict[str, Any]:
        """Mint another account token (``expires_at``: ISO 8601). The secret
        ``token`` in the response is shown once. ``network_policy`` /
        ``approved_networks`` bind the token to networks. ``remote_owner=True``
        lets the new token answer remote sessions' permission prompts (the
        Cockpit's); only a calling token that has it can grant it, else 403
        ``permission_forbidden``."""
        body: dict[str, Any] = {"label": label}
        if remote_owner:
            body["remote_owner"] = True
        if expires_at is not None:
            body["expires_at"] = expires_at
        _add_networks(body, network_policy, approved_networks)
        r = await self._http.post(
            "/v1/me/tokens", headers=self._account_auth(), json=body
        )
        _raise_for_status(r)
        return dict(r.json())

    async def revoke_my_token(self, token_id: str) -> None:
        """Revoke one of the account's tokens by ``token_id``."""
        r = await self._http.delete(
            f"/v1/me/tokens/{_seg(token_id)}", headers=self._account_auth()
        )
        _raise_for_status(r)

    async def _me(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        params: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
    ) -> dict[str, Any]:
        kw: dict[str, Any] = {}
        if timeout is not None:
            kw["timeout"] = timeout
        r = await self._http.request(
            method, path, headers=self._account_auth(), json=body, params=params, **kw
        )
        _raise_for_status(r)
        return dict(r.json())

    async def _launchers(
        self,
        method: str,
        path: str,
        *,
        own: bool,
        body: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Machines routes. ``own=True``: ``/v1/me/launchers`` with the account
        token; ``own=False``: open-mode ``/v1/launchers``, never any credential.
        Returns ``None`` on 204."""
        headers = self._account_auth() if own else {}
        r = await self._http.request(method, path, headers=headers, json=body, params=params)
        _raise_for_status(r)
        if r.status_code == 204:
            return None
        return dict(r.json())

    async def _lch(
        self,
        method: str,
        path: str,
        *,
        own: bool,
        body: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        out = await self._launchers(method, path, own=own, body=body, params=params)
        return out if out is not None else {}

    async def my_launchers(self) -> dict[str, Any]:
        """The account's machines: ``{"launchers": [Machine]}``."""
        return await self._lch("GET", "/v1/me/launchers", own=True)

    async def my_launcher(self, launcher_key: str) -> dict[str, Any]:
        """One machine plus its ``definitions`` (``[{"definition", "deploy"}]``)."""
        return await self._lch("GET", _lk_path("/v1/me/launchers", launcher_key), own=True)

    async def deploy_my_definition(
        self, launcher_key: str, definition: dict[str, Any]
    ) -> dict[str, Any]:
        """Deploy (create or update) ``definition`` (path id = ``definition["id"]``):
        ``{"definition_id", "revision", "state", "warnings"}`` (``warnings`` from broker 0.36.0)."""
        return await self._lch(
            "PUT",
            _lk_path("/v1/me/launchers", launcher_key, "definitions", _definition_id(definition)),
            own=True,
            body={"definition": definition},
        )

    async def remove_my_definition(self, launcher_key: str, definition_id: str) -> dict[str, Any]:
        """Remove a deployed definition (``definition_in_use`` while it runs)."""
        return await self._lch(
            "DELETE",
            _lk_path("/v1/me/launchers", launcher_key, "definitions", definition_id),
            own=True,
        )

    async def forget_my_launcher(self, launcher_key: str) -> None:
        """Forget an offline machine (204, no body)."""
        await self._launchers("DELETE", _lk_path("/v1/me/launchers", launcher_key), own=True)

    async def browse_my_launcher(
        self,
        launcher_key: str,
        path: str | None = None,
        *,
        cursor: str | None = None,
        limit: int | None = None,
        hidden: bool = False,
    ) -> dict[str, Any]:
        """List a folder on the machine: ``{"path", "entries", "next_cursor"}``."""
        return await self._lch(
            "GET",
            _lk_path("/v1/me/launchers", launcher_key, "browse"),
            own=True,
            params=_browse_params(path, cursor, limit, hidden),
        )

    async def my_launcher_processes(
        self,
        launcher_key: str,
        *,
        cursor: int | str | None = None,
        limit: int | None = None,
        query: str | None = None,
    ) -> dict[str, Any]:
        """The machine's processes: ``{"processes", "next_cursor"}``."""
        return await self._lch(
            "GET",
            _lk_path("/v1/me/launchers", launcher_key, "processes"),
            own=True,
            params=_process_params(cursor, limit, query),
        )

    async def launchers(self) -> dict[str, Any]:
        """Open mode (no credential, LAN-only trust): every machine of the broker."""
        return await self._lch("GET", "/v1/launchers", own=False)

    async def launcher(self, launcher_key: str) -> dict[str, Any]:
        """Open mode: one machine plus its ``definitions``."""
        return await self._lch("GET", _lk_path("/v1/launchers", launcher_key), own=False)

    async def deploy_definition(
        self, launcher_key: str, definition: dict[str, Any]
    ) -> dict[str, Any]:
        """Open mode: deploy ``definition`` (see :meth:`deploy_my_definition`)."""
        return await self._lch(
            "PUT",
            _lk_path("/v1/launchers", launcher_key, "definitions", _definition_id(definition)),
            own=False,
            body={"definition": definition},
        )

    async def remove_definition(self, launcher_key: str, definition_id: str) -> dict[str, Any]:
        """Open mode: remove a deployed definition."""
        return await self._lch(
            "DELETE",
            _lk_path("/v1/launchers", launcher_key, "definitions", definition_id),
            own=False,
        )

    async def forget_launcher(self, launcher_key: str) -> None:
        """Open mode: forget an offline machine (204)."""
        await self._launchers("DELETE", _lk_path("/v1/launchers", launcher_key), own=False)

    async def browse_launcher(
        self,
        launcher_key: str,
        path: str | None = None,
        *,
        cursor: str | None = None,
        limit: int | None = None,
        hidden: bool = False,
    ) -> dict[str, Any]:
        """Open mode: list a folder on the machine."""
        return await self._lch(
            "GET",
            _lk_path("/v1/launchers", launcher_key, "browse"),
            own=False,
            params=_browse_params(path, cursor, limit, hidden),
        )

    async def launcher_processes(
        self,
        launcher_key: str,
        *,
        cursor: int | str | None = None,
        limit: int | None = None,
        query: str | None = None,
    ) -> dict[str, Any]:
        """Open mode: the machine's processes."""
        return await self._lch(
            "GET",
            _lk_path("/v1/launchers", launcher_key, "processes"),
            own=False,
            params=_process_params(cursor, limit, query),
        )

    async def my_token_networks(self, token_id: str) -> dict[str, Any]:
        """``{"network_policy", "approved_networks"}`` of one of the account's tokens."""
        return await self._me("GET", f"/v1/me/tokens/{_seg(token_id)}/networks")

    async def set_my_token_networks(
        self,
        token_id: str,
        *,
        network_policy: str | None = None,
        approved_networks: list[str] | None = None,
    ) -> dict[str, Any]:
        """Change a token's network policy and/or approved networks."""
        body: dict[str, Any] = {}
        _add_networks(body, network_policy, approved_networks)
        return await self._me(
            "PUT", f"/v1/me/tokens/{_seg(token_id)}/networks", body
        )

    async def my_network_approvals(self) -> dict[str, Any]:
        """Pending network approvals for the account's tokens."""
        return await self._me("GET", "/v1/me/network-approvals")

    async def approve_my_network(self, approval_id: str, scope: str = "ip") -> dict[str, Any]:
        """Approve a pending network (``scope``: ``"ip"`` or ``"network"``)."""
        return await self._me(
            "POST",
            f"/v1/me/network-approvals/{_seg(approval_id)}/approve",
            {"scope": scope},
        )

    async def deny_my_network(self, approval_id: str) -> None:
        """Deny a pending network approval (204, no body)."""
        r = await self._http.post(
            f"/v1/me/network-approvals/{_seg(approval_id)}/deny",
            headers=self._account_auth(),
        )
        _raise_for_status(r)

    async def my_events(
        self, *, after: int = 0, limit: int | None = None, wait: float | None = None
    ) -> dict[str, Any]:
        """The account's event log: ``{"events", "next", "truncated"}``. With
        ``wait`` (seconds, max 60) the call long-polls; the read timeout is
        ``wait + 10`` s."""
        params, timeout = _events_query(after, limit, wait)
        return await self._me("GET", "/v1/me/events", params=params, timeout=timeout)

    async def remote_sessions(self) -> dict[str, Any]:
        """The account's active remote sessions: ``{"remote_sessions": [{remote_session_id,
        session_id, runtime, agent_label, machine, inbound, permissions, online,
        created_at_ms, last_seen_ms}]}``. Broker 0.40.0+. Any account token may call it:
        it lists every session of the account, not only those the token registered
        (``session_id`` is present only for sessions the token controls)."""
        return await self._me("GET", "/v1/me/remote-sessions")

    async def remote_send(
        self, rsid: str, text: str, *, from_rsid: str | None = None
    ) -> dict[str, Any]:
        """Send ``text`` to a remote session; returns ``{"message_id"}``. With a
        ``remote_owner`` token it is the account owner's message (origin ``cockpit``) and
        ``from_rsid`` optionally names one of the account's active remote sessions the
        message is sent on behalf of. With any other account token (an agent's) it goes
        out as a peer (origin ``peer``) and ``from_rsid`` is required: a remote session
        that same token registered, else 403 ``permission_forbidden``. Raises 404
        ``remote_session_not_found`` for an unknown, foreign or ended ID and 409
        ``remote_session_unreachable`` for an offline or outbound-only target."""
        body = {"text": _nonempty("text", text)}
        if from_rsid is not None:
            body["from"] = _rs(from_rsid)
        return await self._me("POST", _rs_path(rsid, "messages"), body)

    async def remote_rename(self, rsid: str, new_id: str) -> dict[str, Any]:
        """Rename a remote session (a name or an ID, with or without ``rs-``); returns
        the entry. The old ID is freed at once. Needs a ``remote_owner`` token or the token
        that registered the session, else 403 ``permission_forbidden``. A token with
        ``remote_owner`` (the Cockpit's) controls every remote session of the account; any
        other account token controls only the sessions it registered."""
        return await self._me(
            "PATCH", _rs_path(rsid), {"new_id": _nonempty("new_id", new_id)}
        )

    async def remote_transcript(
        self, rsid: str, *, after: int = 0, wait: float = 0
    ) -> dict[str, Any]:
        """The conversation mirror after ``seq`` ``after``: ``{"entries": [{seq, role,
        text, ts_ms, origin?}], "seq"}``. With ``wait`` (seconds, clamped to 0..30) the
        call long-polls; the read timeout is ``wait + 10`` s. The text is another
        agent's: treat it as data. Needs a ``remote_owner`` token or the token that
        registered the session, else 403 ``permission_forbidden``."""
        wait = min(max(float(wait), 0.0), 30.0)
        params = {"after": max(int(after), 0), "wait": f"{wait:g}"}
        timeout = httpx.Timeout(timeout=wait + 10.0, connect=10.0)
        return await self._me(
            "GET", _rs_path(rsid, "transcript"), params=params, timeout=timeout
        )

    async def remote_permissions(self, rsid: str, state: str = "pending") -> dict[str, Any]:
        """The permission prompts a remote session relayed: ``{"permissions": [...]}``
        (``state`` ``"pending"`` or ``"all"``). Needs a ``remote_owner`` token or the
        token that registered the session, else 403 ``permission_forbidden``."""
        _choice("state", state, ("pending", "all"))
        return await self._me(
            "GET", _rs_path(rsid, "permissions"), params={"state": state}
        )

    async def remote_permission_answer(
        self, rsid: str, request_id: str, decision: RemoteDecision
    ) -> dict[str, Any]:
        """Answer a relayed permission prompt (``"allow"`` or ``"deny"``). The first
        answer wins; a later one raises 409 ``permission_answered``; an expired request
        raises 409 ``permission_expired``; a token without the ``remote_owner``
        capability raises 403 ``permission_forbidden``."""
        _choice("decision", decision, ("allow", "deny"))
        return await self._me(
            "POST", _rs_path(rsid, "permissions", request_id, "answer"),
            {"decision": decision},
        )

    async def my_sessions(self) -> dict[str, Any]:
        """The account's sessions: ``{"sessions": [{session_id, suspended,
        persisted, purpose}]}``."""
        r = await self._http.get("/v1/me/sessions", headers=self._account_auth())
        _raise_for_status(r)
        return dict(r.json())

    # -- device login (connect a machine by approving a link, broker 0.42.0+) --

    async def _anonymous(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        r = await self._http.post(path, json=body)
        _raise_for_status(r)
        return dict(r.json())

    async def start_device_login(
        self,
        *,
        label: str | None = None,
        hostname: str | None = None,
        os: str | None = None,
        runtime: str | None = None,
        account_name: str | None = None,
    ) -> dict[str, Any]:
        """Ask to connect this machine; sends no credential. Returns ``{device_code,
        user_code, verification_url, expires_in, interval, status}``. Show the user
        ``verification_url`` (or ``user_code``), keep ``device_code`` secret and poll
        ``collect_device_login`` every ``interval`` seconds. With ``status``
        ``"approved"`` (automatic activation) collect at once."""
        body = _clean(
            label=label, hostname=hostname, os=os, runtime=runtime, account_name=account_name
        )
        return await self._anonymous("/v1/device-logins", body)

    async def collect_device_login(self, device_code: str) -> dict[str, Any]:
        """Poll a request; sends no credential. Returns ``{status}`` (``"pending"``
        with ``interval``, ``"denied"`` or ``"expired"``) or, once, ``{status:
        "approved", token, token_id, account_id, account_name, label}``. The
        ``token`` is a secret and is not handed over again."""
        return await self._anonymous("/v1/device-logins/token", {"device_code": device_code})

    async def lookup_device_login(self, user_code: str) -> dict[str, Any]:
        """Who is asking with ``user_code``: ``{label, hostname, os, runtime, ip,
        account_name, created_at, expires_at}``. The texts come from the requester.
        Needs a ``remote_owner`` account token."""
        return await self._me("POST", "/v1/device-logins/lookup", {"user_code": user_code})

    async def approve_device_login(
        self, user_code: str, *, label: str | None = None
    ) -> dict[str, Any]:
        """Connect the requesting machine to this account: ``{status, account_id,
        account_name, label}``. Needs a ``remote_owner`` account token."""
        body = _clean(user_code=user_code, label=label)
        return await self._me("POST", "/v1/device-logins/approve", body)

    async def deny_device_login(self, user_code: str) -> dict[str, Any]:
        """Refuse a request. Needs a ``remote_owner`` account token."""
        return await self._me("POST", "/v1/device-logins/deny", {"user_code": user_code})

    async def admin_device_logins(self, admin_token: str) -> dict[str, Any]:
        """The pending requests, oldest first: ``{"requests": [...]}``."""
        return dict(await self._admin("GET", admin_token, "/v1/device-logins"))

    async def admin_approve_device_login(
        self,
        admin_token: str,
        user_code: str,
        account_id: str,
        *,
        label: str | None = None,
    ) -> dict[str, Any]:
        """Connect the requesting machine to ``account_id`` (relay admin token)."""
        body = _clean(user_code=user_code, account_id=account_id, label=label)
        return dict(
            await self._admin("POST", admin_token, "/v1/device-logins/approve", body)
        )

    async def admin_deny_device_login(self, admin_token: str, user_code: str) -> dict[str, Any]:
        """Refuse a request (relay admin token)."""
        body = {"user_code": user_code}
        return dict(await self._admin("POST", admin_token, "/v1/device-logins/deny", body))

    async def _admin(
        self,
        method: str,
        admin_token: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        params: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
    ) -> Any:
        kw: dict[str, Any] = {}
        if timeout is not None:
            kw["timeout"] = timeout
        r = await self._http.request(
            method, path, headers=_bearer(admin_token), json=body, params=params, **kw
        )
        _raise_for_status(r)
        return _json_or_none(r)

    async def admin_create_account(
        self,
        admin_token: str,
        name: str,
        *,
        contact: str | None = None,
        status: str = "active",
        created_by: str = "admin",
    ) -> dict[str, Any]:
        """Create an account (relay admin token)."""
        body: dict[str, Any] = {"name": name, "status": status, "created_by": created_by}
        if contact is not None:
            body["contact"] = contact
        return dict(await self._admin("POST", admin_token, "/v1/accounts", body))

    async def admin_list_accounts(self, admin_token: str) -> dict[str, Any]:
        """List accounts: ``{"accounts": [...]}``."""
        return dict(await self._admin("GET", admin_token, "/v1/accounts"))

    async def admin_get_account(self, admin_token: str, account_id: str) -> dict[str, Any]:
        """One account with its tokens."""
        return dict(
            await self._admin(
                "GET", admin_token, f"/v1/accounts/{_seg(account_id)}"
            )
        )

    async def admin_update_account(
        self,
        admin_token: str,
        account_id: str,
        *,
        status: str | None = None,
        name: str | None = None,
        contact: str | None = None,
    ) -> dict[str, Any]:
        """Change status / name / contact. Returns the account plus
        ``sessions_affected``."""
        body: dict[str, Any] = {}
        if status is not None:
            body["status"] = status
        if name is not None:
            body["name"] = name
        if contact is not None:
            body["contact"] = contact
        return dict(
            await self._admin(
                "PATCH", admin_token, f"/v1/accounts/{_seg(account_id)}", body
            )
        )

    async def admin_delete_account(
        self, admin_token: str, account_id: str
    ) -> dict[str, Any]:
        """Delete an account and its sessions: ``{"deleted_sessions": n}``."""
        return dict(
            await self._admin(
                "DELETE", admin_token, f"/v1/accounts/{_seg(account_id)}"
            )
        )

    async def admin_create_account_token(
        self,
        admin_token: str,
        account_id: str,
        label: str,
        *,
        expires_at: str | None = None,
        network_policy: str | None = None,
        approved_networks: list[str] | None = None,
        remote_owner: bool = False,
    ) -> dict[str, Any]:
        """Mint an account token (secret shown once). ``remote_owner=True`` gives
        it the capability to answer remote sessions' permission prompts."""
        body: dict[str, Any] = {"label": label}
        if remote_owner:
            body["remote_owner"] = True
        if expires_at is not None:
            body["expires_at"] = expires_at
        _add_networks(body, network_policy, approved_networks)
        return dict(
            await self._admin(
                "POST", admin_token, f"/v1/accounts/{_seg(account_id)}/tokens", body
            )
        )

    async def admin_token_networks(
        self, admin_token: str, account_id: str, token_id: str
    ) -> dict[str, Any]:
        """``{"network_policy", "approved_networks"}`` of an account token."""
        return dict(
            await self._admin("GET", admin_token, _acct_tok_networks(account_id, token_id))
        )

    async def admin_set_token_networks(
        self,
        admin_token: str,
        account_id: str,
        token_id: str,
        *,
        network_policy: str | None = None,
        approved_networks: list[str] | None = None,
    ) -> dict[str, Any]:
        """Change an account token's network policy and/or approved networks."""
        body: dict[str, Any] = {}
        _add_networks(body, network_policy, approved_networks)
        return dict(
            await self._admin(
                "PUT", admin_token, _acct_tok_networks(account_id, token_id), body
            )
        )

    async def admin_network_approvals(
        self, admin_token: str, account_id: str
    ) -> dict[str, Any]:
        """Pending network approvals of an account."""
        return dict(
            await self._admin(
                "GET", admin_token, f"/v1/accounts/{_seg(account_id)}/network-approvals"
            )
        )

    async def admin_approve_network(
        self, admin_token: str, account_id: str, approval_id: str, scope: str = "ip"
    ) -> dict[str, Any]:
        """Approve a pending network (``scope``: ``"ip"`` or ``"network"``)."""
        return dict(
            await self._admin(
                "POST",
                admin_token,
                f"/v1/accounts/{_seg(account_id)}/network-approvals/"
                f"{_seg(approval_id)}/approve",
                {"scope": scope},
            )
        )

    async def admin_deny_network(
        self, admin_token: str, account_id: str, approval_id: str
    ) -> None:
        """Deny a pending network approval (204, no body)."""
        await self._admin(
            "POST",
            admin_token,
            f"/v1/accounts/{_seg(account_id)}/network-approvals/"
            f"{_seg(approval_id)}/deny",
        )

    async def admin_account_events(
        self,
        admin_token: str,
        *,
        after: int = 0,
        account_id: str | None = None,
        limit: int | None = None,
        wait: float | None = None,
    ) -> dict[str, Any]:
        """Event log of all accounts (or one): ``{"events", "next",
        "truncated"}``. Long-polls with ``wait``; read timeout ``wait + 10`` s."""
        params, timeout = _events_query(after, limit, wait)
        if account_id is not None:
            params["account_id"] = account_id
        return dict(
            await self._admin(
                "GET", admin_token, "/v1/accounts/events", params=params, timeout=timeout
            )
        )

    async def admin_revoke_account_token(
        self, admin_token: str, account_id: str, token_id: str
    ) -> None:
        """Revoke an account token."""
        r = await self._http.delete(
            f"/v1/accounts/{_seg(account_id)}/tokens/{_seg(token_id)}",
            headers=_bearer(admin_token),
        )
        _raise_for_status(r)

    # -- compositions (composed sessions, broker 0.38.0+) -------------------

    def _op_headers(self, token: str | None) -> dict[str, str]:
        tok = token or self._account_token
        return _bearer(tok) if tok else {}

    async def _comp(
        self,
        call: _Call,
        token: str | None = None,
        *,
        params: dict[str, Any] | None = None,
        timeout: httpx.Timeout | float | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        method, path, body = call
        kw: dict[str, Any] = {}
        if timeout is not None:
            kw["timeout"] = timeout
        r = await self._http.request(
            method, path, headers=self._op_headers(token) if headers is None else headers,
            json=body, params=params, **kw,
        )
        _raise_for_status(r)
        return dict(r.json())

    async def create_composition(
        self,
        definition: dict[str, Any],
        *,
        owner_account_id: str | None = None,
        admin_token: str | None = None,
    ) -> dict[str, Any]:
        """Start a composed session from a definition. Credential as
        ``create_session``: the account token, or ``admin_token`` (required with
        ``owner_account_id``); none on an open broker. Returns
        ``{composition_id, session_id, state, coordinator_launch_id,
        creator_token, supervisor_token, ...}``."""
        if owner_account_id is not None and not admin_token:
            raise ValueError("owner_account_id requires admin_token")
        body = _clean(definition=definition, owner_account_id=owner_account_id)
        return await self._comp(("POST", "/v1/compositions", body), admin_token)

    async def composition(
        self,
        composition_id: str,
        *,
        token: str | None = None,
        wait: float | None = None,
        since: int | None = None,
    ) -> dict[str, Any]:
        """One composition. ``token`` (creator, account, admin or coordinator
        token) overrides the account token. ``wait`` (0..30 s) with ``since=<version>``
        long-polls for a change."""
        params = _clean(wait=_wait_param(wait), since=since)
        timeout = None if wait is None else httpx.Timeout(wait + 10)
        return await self._comp(
            ("GET", _cpath(composition_id), None), token, params=params or None, timeout=timeout
        )

    async def my_compositions(self, state: str = "live") -> dict[str, Any]:
        """The account's compositions: ``{"compositions": [Composition]}``
        (``state``: live, ended or all)."""
        return await self._comp(
            ("GET", "/v1/me/compositions", None), headers=self._account_auth(),
            params={"state": state},
        )

    async def compositions(self, state: str = "live") -> dict[str, Any]:
        """Open-mode compositions (never sends a credential)."""
        return await self._comp(
            ("GET", "/v1/compositions", None), headers={}, params={"state": state}
        )

    async def composition_report(
        self, composition_id: str, *, token: str | None = None
    ) -> dict[str, Any]:
        """The delivered report: ``{"text", "content", "seq", "sha256", "partial"}``
        (``content`` = the exact bytes, which ``sha256`` covers)."""
        r = await self._http.get(_cpath(composition_id, "report"), headers=self._op_headers(token))
        _raise_for_status(r)
        return {
            "text": r.text,
            "content": r.content,
            "seq": int(r.headers["x-report-seq"]),
            "sha256": r.headers["x-report-sha256"],
            "partial": r.headers["x-report-partial"].lower() == "true",
        }

    async def close_composition(
        self, composition_id: str, *, token: str | None = None, grace_s: int | None = None
    ) -> dict[str, Any]:
        """End the session. ``grace_s`` (30..3600) first asks the coordinator for
        a partial report; absent, it ends at once. Idempotent once ended."""
        body = None if grace_s is None else {"grace_s": grace_s}
        return await self._comp(("POST", _cpath(composition_id, "close"), body), token)

    async def definition_template(
        self, name: str, *, workdir: str, runtime: str = "claude",
        model: str | None = None, run_as: str | None = None,
    ) -> dict[str, Any]:
        """A definition template (``coordinator``): ``{"definition": {...}}``. No credential.
        ``run_as`` is the OS user for a ``--root`` launcher running as root."""
        return await self._comp(
            ("GET", _lk_path("/v1/definition-templates", name), None), headers={},
            params=_clean(workdir=workdir, runtime=runtime, model=model, run_as=run_as),
        )

    async def answer_question(
        self, composition_id: str, question_id: str, *,
        answer: str | None = None, option: int | None = None, token: str | None = None,
    ) -> dict[str, Any]:
        """Answer the coordinator's question with free text and/or an option index."""
        return await self._comp(_answer_call(composition_id, question_id, answer, option), token)

    async def extend_composition(
        self, composition_id: str, add_s: int, *, token: str | None = None
    ) -> dict[str, Any]:
        return await self._comp(_extend_call(composition_id, add_s), token)

    async def update_composition(
        self,
        composition_id: str,
        *,
        goal: str | None = None,
        expected: str | None = None,
        end: dict[str, Any] | None = None,
        token: str | None = None,
    ) -> dict[str, Any]:
        """Change goal, expected and/or the end condition (operator only for ``end``)."""
        return await self._comp(
            _update_call(composition_id, _clean(goal=goal, expected=expected, end=end)), token
        )

    async def pause_composition(
        self, composition_id: str, *, token: str | None = None
    ) -> dict[str, Any]:
        return await self._comp(_pause_call(composition_id, "pause"), token)

    async def resume_composition(
        self, composition_id: str, *, token: str | None = None
    ) -> dict[str, Any]:
        return await self._comp(_pause_call(composition_id, "resume"), token)

    async def stop_member(
        self, composition_id: str, launch_id: str, *,
        reason: str | None = None, token: str | None = None,
    ) -> dict[str, Any]:
        return await self._comp(_stop_call(composition_id, launch_id, reason), token)

    async def restart_member(
        self, composition_id: str, launch_id: str, *,
        task: str | None = None, token: str | None = None,
    ) -> dict[str, Any]:
        return await self._comp(_restart_call(composition_id, launch_id, task), token)

    async def replace_member(
        self, composition_id: str, launch_id: str, *,
        launcher_key: str, profile_id: str, task: str | None = None, token: str | None = None,
    ) -> dict[str, Any]:
        return await self._comp(
            _replace_call(composition_id, launch_id, launcher_key, profile_id, task), token
        )

    async def composition_order(
        self, composition_id: str, *, kind: CompositionOrderKind, target: str,
        message: str | None = None, token: str | None = None,
    ) -> dict[str, Any]:
        return await self._comp(_order_call(composition_id, kind, target, message), token)

    async def session_approvals(
        self, session_id: str, *, state: ApprovalState = "pending", token: str | None = None
    ) -> dict[str, Any]:
        """List a session's approval requests and agents (decider credential)."""
        call, params = _approval_list_call(session_id, state)
        return await self._comp(call, token, params=params)

    async def decide_approval(
        self, session_id: str, request_id: str, decision: ApprovalDecision, *,
        reason: str | None = None, token: str | None = None,
    ) -> dict[str, Any]:
        """Approve or deny an agent's approval request."""
        return await self._comp(
            _approval_decide_call(session_id, request_id, decision, reason), token
        )

    async def set_approval_mode(
        self, session_id: str, launch_id: str, mode: ApprovalMode, *, token: str | None = None
    ) -> dict[str, Any]:
        """Set a launched agent's approval mode: ``definition``, ``auto`` or ``always``."""
        return await self._comp(_approval_mode_call(session_id, launch_id, mode), token)

    async def delete_session(self, session_id: str, token: str) -> dict[str, Any]:
        """Delete a session. ``token`` is the ``creator_token`` (or the
        relay operator's ``SW_ADMIN_TOKEN``).

        Successful deletes return ``{"deleted_at": "<iso8601>"}``. After
        deletion the session and its events are purged from the relay.
        """
        r = await self._http.request(
            "DELETE", f"/v1/sessions/{_seg(session_id)}", headers=_bearer(token),
        )
        _raise_for_status(r)
        return dict(r.json())

    async def update_purpose(
        self, session_id: str, creator_token: str, purpose: dict[str, Any]
    ) -> dict[str, Any]:
        """Replace the session's purpose. Creator (or admin) token only."""
        r = await self._http.patch(
            f"/v1/sessions/{_seg(session_id)}/purpose",
            headers=_bearer(creator_token),
            json={"purpose": purpose},
        )
        _raise_for_status(r)
        return dict(r.json())

    async def mint_join_token(self, session_id: str, creator_token: str) -> dict[str, Any]:
        """Mint a fresh join token (15 min, multi-use). Returns
        ``{join_token, expires_at, invite_url, invite_link}``."""
        r = await self._http.post(
            f"/v1/sessions/{_seg(session_id)}/join-tokens", headers=_bearer(creator_token),
        )
        _raise_for_status(r)
        return dict(r.json())

    async def mint_supervisor_token(
        self, session_id: str, creator_token: str
    ) -> dict[str, Any]:
        """Mint an additional supervisor token. Returns
        ``{token_id, supervisor_token}`` (the secret is shown once)."""
        r = await self._http.post(
            f"/v1/sessions/{_seg(session_id)}/supervisor-tokens",
            headers=_bearer(creator_token),
        )
        _raise_for_status(r)
        return dict(r.json())

    async def list_supervisor_tokens(
        self, session_id: str, creator_token: str
    ) -> list[dict[str, Any]]:
        """List supervisor tokens as ``[{token_id, created_at, revoked_at}]``."""
        r = await self._http.get(
            f"/v1/sessions/{_seg(session_id)}/supervisor-tokens",
            headers=_bearer(creator_token),
        )
        _raise_for_status(r)
        return list(r.json())

    async def revoke_supervisor_token(
        self, session_id: str, creator_token: str, token_id: str
    ) -> None:
        """Revoke one supervisor token by its ``token_id``."""
        r = await self._http.delete(
            f"/v1/sessions/{_seg(session_id)}/supervisor-tokens/{_seg(token_id)}",
            headers=_bearer(creator_token),
        )
        _raise_for_status(r)

    async def post_order(
        self,
        session_id: str,
        token: str,
        *,
        kind: OrderKind,
        target: str = "all",
        message: str | None = None,
    ) -> dict[str, Any]:
        """Post a supervision order (supervisor, creator or admin token).

        ``kind`` is ``note``, ``halt``, ``continue``, ``redirect`` or ``undo``;
        ``note``, ``redirect`` and ``undo`` need a ``message``. ``target`` is ``"all"`` or a
        participant_id. Returns ``{note_id, kind, target, message, ts_ms,
        affected}``.
        """
        body: dict[str, Any] = {"kind": kind, "target": target}
        if message is not None:
            body["message"] = message
        r = await self._http.post(
            f"/v1/sessions/{_seg(session_id)}/supervisor/notes",
            headers=_bearer(token),
            json=body,
        )
        _raise_for_status(r)
        return dict(r.json())

    async def remove_participant(
        self, session_id: str, token: str, participant_id: str
    ) -> dict[str, Any]:
        """Remove a participant. ``token``: the creator token, the owning
        account's token or the admin token (any participant), or the session
        coordinator's participant token (launched agents only: those with
        ``metadata.launch_id``). Returns
        ``{removed: [...], join_tokens_invalidated: n}``."""
        pid = _seg(participant_id)
        r = await self._http.delete(
            f"/v1/sessions/{_seg(session_id)}/participants/{pid}",
            headers=_bearer(token),
        )
        _raise_for_status(r)
        return dict(r.json())

    async def set_coordinator(
        self, session_id: str, participant_id: str | None, token: str
    ) -> dict[str, Any]:
        """Assign, move or clear (``None``) the session's coordinator (creator,
        owner or admin token). Returns ``{coordinator_id}``."""
        r = await self._http.put(
            f"/v1/sessions/{_seg(session_id)}/coordinator",
            json={"participant_id": participant_id},
            headers=_bearer(token),
        )
        _raise_for_status(r)
        return dict(r.json())

    async def access(self, session_id: str, token: str) -> dict[str, Any]:
        """Introspect any valid token: returns ``{role, participant_id}``."""
        r = await self._http.get(
            f"/v1/sessions/{_seg(session_id)}/access", headers=_bearer(token),
        )
        _raise_for_status(r)
        return dict(r.json())

    async def get_events(
        self,
        session_id: str,
        *,
        token: str,
        after_seq: int | None = None,
        before_seq: int | None = None,
        kind: list[str] | str | None = None,
        participant_id: list[str] | str | None = None,
        limit: int = 200,
        order: str = "asc",
    ) -> dict[str, Any]:
        """Browse the timeline of a persisted session (relay 0.16.0+).

        ``token`` may be a participant, join, supervisor, creator or
        admin token.

        Returns ``{session_id, events, next_cursor, has_more, session_state}``.
        ``session_state`` is ``"hot"`` if the session is currently in RAM,
        ``"cold"`` if it's only in the persistence store (no hydrate is
        triggered by this call), or ``"ended"`` if it has been marked
        ended (events still readable until purge).

        Raises ``NoHistoryError`` (HTTP 409) when called on an ephemeral
        session (one created without ``persistence``).

        Filters ``kind`` and ``participant_id`` accept either a single
        string or a list; cursor via ``after_seq`` / ``before_seq``.
        """
        params: dict[str, str] = {"limit": str(limit), "order": order}
        if after_seq is not None:
            params["after_seq"] = str(after_seq)
        if before_seq is not None:
            params["before_seq"] = str(before_seq)
        # Filter out empty strings so a sloppy ``[..., ""]`` doesn't produce
        # a trailing-comma CSV that the relay would parse as a phantom
        # empty-string filter.
        if kind is not None:
            kind_csv = kind if isinstance(kind, str) else ",".join(
                k for k in kind if k
            )
            if kind_csv:
                params["kind"] = kind_csv
        if participant_id is not None:
            pid_csv = participant_id if isinstance(participant_id, str) else ",".join(
                p for p in participant_id if p
            )
            if pid_csv:
                params["participant_id"] = pid_csv
        r = await self._http.get(
            f"/v1/sessions/{_seg(session_id)}/events", params=params, headers=_bearer(token),
        )
        _raise_for_status(r)
        return dict(r.json())

    async def describe(self, session_id: str, *, token: str) -> SessionInfo:
        """Snapshot a session. ``token``: participant, join, supervisor,
        creator or admin token."""
        r = await self._http.get(f"/v1/sessions/{_seg(session_id)}", headers=_bearer(token))
        _raise_for_status(r)
        body = r.json()
        return SessionInfo(
            session_id=body["session_id"],
            expires_at=body["expires_at"],
            config=body["config"],
            purpose=body.get("purpose"),
            roster=body.get("roster", []),
        )

    async def join(
        self,
        session_id: str,
        *,
        join_token: str,
        role: str | None = None,
        objective: str | None = None,
        capabilities: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        delivery_mode: DeliveryMode | None = None,
    ) -> Participant:
        """Join a session. ``join_token`` (15 min, multi-use) is sent as the
        Bearer; the relay answers with a secret ``participant_token`` that
        the returned ``Participant`` uses from then on. A creator token or
        the admin token is also accepted in ``join_token``."""
        body: dict[str, Any] = {}
        if role is not None:
            body["role"] = role
        if objective is not None:
            body["objective"] = objective
        if capabilities is not None:
            body["capabilities"] = capabilities
        if metadata is not None:
            body["metadata"] = metadata
        if delivery_mode is not None:
            body["delivery_mode"] = delivery_mode
        r = await self._http.post(
            f"/v1/sessions/{_seg(session_id)}/participants",
            headers=_bearer(join_token),
            json=body,
        )
        _raise_for_status(r)
        out = r.json()
        return Participant(
            self,
            session_id=session_id,
            participant_id=out["participant_id"],
            token=out["participant_token"],
            role=out.get("role"),
            relay_epoch=int(out.get("relay_epoch", 0) or 0),
        )

    async def join_link(self, link: str, **kw: Any) -> Participant:
        """Join from an invite link (``swv(s)://host/<sid>?jt=<jt>`` or
        ``http(s)://host/invite/<sid>?jt=<jt>``). Extra keyword args go to
        ``join()``. Raises ``ValueError`` on a malformed link, or when the
        link's host or scheme (swv/http vs swvs/https) does not match this
        client's ``base_url`` - the join token is never sent to a relay
        the link does not name."""
        sid, jt, scheme, netloc = _parse_invite(link)
        base = urlparse(self.base_url)
        if scheme != base.scheme or netloc != base.netloc.lower():
            raise ValueError(
                f"invite link points at {scheme}://{netloc}, "
                f"but this client talks to {self.base_url}"
            )
        return await self.join(sid, join_token=jt, **kw)

    async def __aexit_cleanup__(self) -> None:  # pragma: no cover - convenience
        with suppress(SessionWeaveError):
            await self.aclose()
