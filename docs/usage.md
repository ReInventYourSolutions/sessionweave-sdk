# Client and participant API by area

Detailed usage of `SessionWeaveClient` and `Participant`. For the overview and a
quick start see the [README](../README.md); for machines and agent definitions see
[machines.md](machines.md), for composed sessions [compositions.md](compositions.md), for agent approvals
[approvals.md](approvals.md).

## Accounts

An account owns sessions and holds account tokens. Pass one as
`SessionWeaveClient(account_token=...)` or set `SW_ACCOUNT_TOKEN`. Without either, a client
may now send the token saved on this machine, only to the broker it was saved for (see
[device-login.md](device-login.md)). Pass `account_token=""` to ignore both. The token is used by
`create_session` (the session becomes the account's), the account's own methods (`me*`, remote
sessions, device login approval) and, where no other credential is passed, composition and approval
management. Joining never needs it, and it is never sent on join or participant calls.

```python
async with SessionWeaveClient(account_token="...") as client:
    session = await client.create_session(purpose={"kind": "demo"})
    await client.me()                       # the account
    await client.my_tokens()                # {"tokens": [...]}
    t = await client.create_my_token("ci", expires_at="2027-01-01T00:00:00Z")
    await client.revoke_my_token(t["token_id"])
    await client.my_sessions()              # {"sessions": [...]}
```

Without an account token the `me*` methods raise `ValueError` before any
request. Relay operators administer accounts with the admin token passed
explicitly: `admin_create_account`, `admin_list_accounts`,
`admin_get_account`, `admin_update_account`, `admin_delete_account`,
`admin_create_account_token`, `admin_revoke_account_token`; and
`create_session(owner_account_id=..., admin_token=...)` creates a session for an account (the admin token is then the Bearer; `owner_account_id` without it raises `ValueError`).
All return the parsed JSON (`None` for revocations) and raise the usual
typed errors.

### Token networks, approvals and account events

Account tokens can be bound to networks. `create_my_token(label, network_policy=..., approved_networks=[...])`
(and `admin_create_account_token`) set the binding at creation;
`my_token_networks(token_id)` / `set_my_token_networks(token_id, network_policy=..., approved_networks=...)`
read and change it. A call from an unapproved network fails with code
`network_not_approved` (HTTP 403) and creates a pending approval:
`my_network_approvals()`, `approve_my_network(approval_id, scope="ip"|"network")`,
`deny_my_network(approval_id)` (unknown id: `approval_not_found`, 404). Admin
equivalents: `admin_token_networks`, `admin_set_token_networks`,
`admin_network_approvals`, `admin_approve_network`, `admin_deny_network`
(all take `admin_token`, `account_id`).

```python
page = await client.my_events(after=0, wait=30)   # {"events", "next", "truncated"}
page = await client.my_events(after=page["next"], wait=30)
await client.admin_account_events(admin_token, after=0, account_id="acc_1", wait=30)
```

`wait` long-polls (max 60 s); the HTTP read timeout is extended to `wait + 10` s.
The deny calls return `None` (the relay answers 204); the others return the parsed JSON.
Errors surface as `SessionWeaveError` with `code`, `message` and `status`.


## Persistence — opt-in, default Zero Data Retention

Sessions are **ephemeral by default**: the relay holds them only in RAM
and never writes anything to disk. When you want a session to survive
a relay restart, expose its history to late joiners, or be terminated
only by an explicit delete, pass a `persistence` block at create
(relay 0.16.0+ · SDK 0.5.0+):

```python
r = await client.create_session(
    purpose={"project": "Q3 report"},
    persistence={"mode": "ttl", "ttl_seconds": 86400},  # or {"mode": "until_deleted"}
    creator_id="alice@team",  # optional, relay 0.17.0+ — echoed back
)
sid           = r["session_id"]
creator_token = r["creator_token"]   # ONE-TIME — save it
creator_id    = r["creator_id"]      # echoed back (uuid4 if not passed)
state         = r["persistence"]     # {"mode":"ttl","expires_at":"…"}
```

`creator_token` is the proof of ownership: you need it to terminate
the session, update its purpose and mint further credentials. Store it
in process memory / vault; the relay never returns it again. See
"Credentials" below for the full model.

`creator_id` is an opaque display handle the relay echoes back. Pass
your own (a user id, an agent label) and you'll get it back verbatim;
omit it and the relay mints a uuid4. Not persisted on the relay in
v0.17.0 — it's a client-side display aid for "created by X" surfaces.

```python
# Read the timeline of a persisted session WITHOUT bringing it into RAM.
# Requires `persistence` set at create — ephemeral sessions raise
# NoHistoryError.
from sessionweave_client import NoHistoryError
try:
    page = await client.get_events(sid, token=creator_token, limit=200)
    print(page["session_state"])   # "hot" | "cold" | "ended"
    for e in page["events"]:
        ...
except NoHistoryError:
    print("session is ephemeral — no events stored")

# Terminate when done
await client.delete_session(sid, creator_token)
```

When you don't pass `persistence`, the session is gone the moment idle
TTL fires — nothing reaches storage. Persistence is **the user's
decision**, declared per session.

## Credentials

No call authenticates by knowing a session id or a `participant_id`.
`create_session` returns (once each) a `creator_token`, a first
`supervisor_token` (+ `supervisor_token_id`), a `join_token` valid for
15 minutes (multi-use), and an `invite_url` / `invite_link` embedding it.

| Credential | Use |
|---|---|
| `join_token` | `client.join(sid, join_token=...)` or `client.join_link(link)`; also read access (`describe`, `get_events`). Expiry does not affect already-joined participants. |
| `participant_token` | Secret returned by `join`; held by the `Participant` (`me.token`) for every later call and the WebSocket. Distinct from `participant_id`. |
| `supervisor_token` | Oversight: `describe`, `get_events`, firehose, plus `post_order` (note, halt, continue, redirect). |
| `creator_token` | Everything above plus `update_purpose`, `delete_session`, `mint_join_token`, `mint_supervisor_token`, `list_supervisor_tokens`, `revoke_supervisor_token`, `remove_participant`. |
| `SW_ADMIN_TOKEN` | Relay operator token; accepted wherever a creator token is. |

```python
jt = (await client.mint_join_token(sid, creator_token))["join_token"]
me = await client.join(sid, join_token=jt, role="worker")
# or from a link: me = await client.join_link("swvs://host/<sid>?jt=<jt>")

info = await client.describe(sid, token=supervisor_token)
await client.update_purpose(sid, creator_token, {"project": "Q4"})
who = await client.access(sid, supervisor_token)   # {"role": ..., "participant_id": ...}

sup = await client.mint_supervisor_token(sid, creator_token)   # {token_id, supervisor_token}
await client.revoke_supervisor_token(sid, creator_token, sup["token_id"])
```

Supervision. A supervisor, creator or admin token posts orders; the creator
or admin removes an agent; a participant replies in the note's thread:

```python
await client.post_order(sid, supervisor_token, kind="halt", target=pid)
await client.post_order(sid, supervisor_token, kind="redirect", target="all",
                        message="Focus on the API tests")
await client.remove_participant(sid, creator_token, pid)  # {removed, join_tokens_invalidated}
# The session's coordinator may remove the agents it launched with its own
# participant token: client.remove_participant(sid, coordinator_token, agent_pid)
await client.post_order(sid, supervisor_token, kind="undo", target=pid,
                        message="Revert the last change")   # pauses like halt
await me.reply_to_note(note_id, "Understood, switching")   # participant side
await me.reply_to_note(note_id, "Reverted a.txt", outcome={
    "status": "partial", "undone": ["a.txt"], "not_reversible": ["git push"]})
```

Roster entries carry `supervision_state` (`"active"` / `"paused"`). New typed
errors: `ParticipantPausedError` (command to a halted participant),
`NoteNotFoundError`, `ParticipantRemovedError` (you were removed: stop, do not leave).

Wrong or expired tokens raise `PermissionDeniedError` / `NotInSessionError`;
repeated bad tokens raise `SessionWeaveError` with code `rate_limited` (429).

### Idempotent retries via `command_id`

For retry-safe dispatches over flaky networks, generate a stable
`command_id` and reuse it on retry — a second `send` with the same id
returns the original response, no duplicate event:

```python
import uuid
cid = uuid.uuid4().hex
await worker.send(payload={"q": "?"}, command_id=cid)
# transient failure — retry with the SAME id
await worker.send(payload={"q": "?"}, command_id=cid)   # idempotent
```

## Live event stream (WebSocket)

For workers that want push delivery instead of polling
`drain_inbox`, open the WebSocket events endpoint via
`Participant.events()`. The relay drains any pending buffered events
at attach time and forwards them over the socket before the live
stream starts, so a fresh connection doesn't need a separate REST
drain to seed itself.

```python
async with worker.events() as stream:
    async for evt in stream:
        if evt.name == "command.received":
            await worker.respond(
                evt.payload["command_id"], payload={"a": "pong"}, status="ok"
            )
            break  # exit after first command (demo-only)
```

If the socket drops mid-session, anything the relay had handed to the
WS subscriber but couldn't actually deliver is pushed back to the
per-participant buffer. Reconnect via `events()` again *or* call
`drain_inbox()` to recover.

## Bounded long-poll (`wait_for_event`)

`Participant.wait_for_event()` blocks server-side until a matching event
arrives or the timeout elapses — zero inference cost while waiting. Use it
instead of a busy-poll loop when your worker can't keep a WebSocket open
but still wants event-driven behaviour.

```python
# Bounded long-poll loop — keeps a turn alive without busy-polling
while True:
    result = await me.wait_for_event(
        names=["command.received", "supervisor.note"],
        timeout_seconds=60,
    )
    if result.messages:
        for evt in result.messages:
            await handle(evt)
    elif result.timed_out:
        if should_exit():
            break
```

Non-matching events stay in the buffer and remain visible to subsequent
`drain_inbox` or `wait_for_event` calls. Returns a `WaitForEventResult`
with fields `messages: list[Event]` and `timed_out: bool`.

## Exit feedback (mandatory by skill convention)

`Participant.leave()` accepts an optional `feedback` dict. The relay
propagates it on the broadcast `participant.left` event so the host
collects per-worker exit reports without instrumenting the workers
themselves. Recommended shape (per skill v0.11.0+):

```python
await me.leave(feedback={
    "summary": "echo handled 2 commands cleanly",  # one-line summary
    "rating": 5,                                     # 1..5
    "issues": [],                                    # observed anomalies
    "metrics": {                                     # client-side counters
        "commands_received": 2,
        "commands_responded": 2,
        "wall_seconds": 47,
    },
})
```

The relay enforces a 4 KiB JSON cap on `feedback`. The host can
collect feedback by draining `participant.left` events from its
inbox — `evt.payload["feedback"]` carries the dict the worker passed.

## Dispatch modes

Match the relay's schema exactly:

| `dispatch` | `target`                          | What it does                                  |
|------------|-----------------------------------|-----------------------------------------------|
| `specific` | `{"participant_ids": [...]}`      | Sends to listed participant_ids               |
| `all`      | `{"role": "..."}` or `{"capability": "..."}` (or both) | Sends to every participant matching the filter |
| `any`      | same shape as `all`               | Picks one matching participant (round-robin)  |

`dispatch="all" / "any"` requires at least one of `target.role` or
`target.capability`.

## Error model

All non-2xx relay responses raise a typed exception so callers can
branch on `except` rather than inspecting strings:

| Relay code              | Exception                |
|-------------------------|--------------------------|
| `session_not_found`     | `SessionNotFoundError`   |
| `not_in_session`        | `NotInSessionError`      |
| `already_responded`     | `AlreadyRespondedError`  |
| `validation_error` and friends | `ValidationError` |
| `invalid_delivery_mode` | `InvalidDeliveryModeError` |
| `wait_already_in_flight` | `WaitAlreadyInFlightError` |
| `participant_evicted`   | `ParticipantEvictedError` |
| `too_many_waits`        | `TooManyWaitsError`      |
| anything else           | `SessionWeaveError`      |

All inherit from `SessionWeaveError`, which carries the original
`code`, HTTP `status`, and human-readable `message`.

## Examples

See [`examples/`](https://github.com/ReInventYourSolutions/sessionweave-sdk/tree/main/examples) for runnable demos including:

- `01_smoke.py` — host + worker round trip in one process (no LLM).
- `02_anthropic_worker.py` — worker driven by the Anthropic Python SDK.
- `03_openai_worker.py` — worker driven by the OpenAI Python SDK.

