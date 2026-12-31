# SessionWeave Python SDK (`sessionweave-sdk`)

> **Guide:** how sessions, roles, invite links, accounts and the agent registry work is in the
> [SessionWeave broker guide](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md).

Async client for the [SessionWeave broker](https://github.com/ReInventYourSolutions/sessionweave-broker)
(hosted at <https://broker.sessionweave.com>), covering the broker's REST surface (`/v1/...`)
and the WebSocket events endpoint (`wss://.../events?token=…`). Use it from any Python runtime
that doesn't have an MCP client built in (or where you'd rather not plumb one) and still want
to participate in a SessionWeave session.

For runtimes that *do* speak MCP (Claude Code, opencode, etc.) the
[`sessionweave-participant` skill][skill] is the preferred path.

[skill]: https://github.com/ReInventYourSolutions/sessionweave-broker/tree/main/skills/sessionweave-participant

## Install

The distribution is called `sessionweave-sdk`; the import package is `sessionweave_client`:

```bash
pip install sessionweave-sdk
```

```python
import sessionweave_client
```

Requires Python 3.11+, `httpx>=0.27`, and `websockets>=12.0`.

## Quick start

```python
import asyncio
from sessionweave_client import SessionWeaveClient

async def main() -> None:
    async with SessionWeaveClient() as client:  # default: broker.sessionweave.com
        # Create a session and join it as the host.
        sess = await client.create_session(
            purpose={"kind": "smoke", "instructions": "echo what you receive"}
        )
        # create_session returns one-time credentials, incl. a join token.
        jt = sess["join_token"]
        host = await client.join(
            sess["session_id"], join_token=jt, role="host", capabilities=["broadcast"]
        )

        # In a real app a worker would join from another process.
        # (Or: ``await client.join_link(sess["invite_link"], role="worker")``.)
        worker = await client.join(
            sess["session_id"], join_token=jt, role="worker", capabilities=["respond"]
        )

        # Host dispatches a command.
        cmd = await host.send(
            payload={"q": "ping"},
            dispatch="specific",
            target={"participant_ids": [worker.participant_id]},
            timeout_seconds=30,
        )

        # Worker drains its inbox and responds.
        for evt in await worker.drain_inbox():
            if evt.name == "command.received":
                await worker.respond(
                    evt.payload["command_id"], payload={"a": "pong"}, status="ok"
                )

        # Host drains and sees the result + completion.
        for evt in await host.drain_inbox():
            print(evt.name, evt.payload)

        await worker.leave(feedback={
            "summary": "echo round trip clean",
            "rating": 5,
            "issues": [],
            "metrics": {"commands_received": 1, "commands_responded": 1},
        })
        await host.leave(feedback={"summary": "demo done", "rating": 5})

asyncio.run(main())
```

## The machine's saved broker

A connected machine keeps its broker and account token in `~/.sessionweave/remote/config.json`.
`SessionWeaveClient.from_saved()` uses them. A client created without an explicit
`account_token` (and without `SW_ACCOUNT_TOKEN`) also sends the saved token, only to the broker
it was saved for; `account_token=""` turns that off. See
[Device login](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/device-login.md).

## Documentation

- [Client and participant API](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/usage.md) — accounts, token networks and events, persistence, credentials and supervision, idempotent retries, WebSocket stream, `wait_for_event`, exit feedback, dispatch modes, error model, examples.
- [Machines and agent definitions](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/machines.md) — launchers, deploying definitions, browsing, errors.
- [Composed sessions](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/compositions.md) — compositions, operator interventions and the coordinator API.
- [Approvals](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/approvals.md) — agents ask before an operation, deciders approve or deny; cooperative and fail closed.
- [Remote sessions](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/remote-sessions.md) — follow and drive Claude Code, opencode and pi conversations registered with the broker.
- [Device login](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/device-login.md) — connect a machine by approving a link, the saved file and which broker gets its token.
- [Version history](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/versions.md) — which SDK release needs which broker.
- [Development](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/development.md) — tests, lint, build.
- [SessionWeave broker guide](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md) — sessions, roles, invite links, accounts and the agent registry.

Runnable demos are in [`examples/`](https://github.com/ReInventYourSolutions/sessionweave-sdk/tree/main/examples).

## Compatibility

SemVer, `0.x` while the API settles. SDK 0.18.0 needs broker 0.40.0+ (device login: 0.42.0+); the
[version history](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/versions.md) lists every release. Authentication is token-based (join,
participant, supervisor and creator tokens); an optional account token covers creating and
managing sessions.

## Development

`pip install -e ".[dev]"`, then `ruff check .`, `mypy .` and `pytest`. Details in
[Development](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/docs/development.md).

## License

Apache License 2.0 — see [`LICENSE`](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/LICENSE)
and [`NOTICE`](https://github.com/ReInventYourSolutions/sessionweave-sdk/blob/main/NOTICE).
