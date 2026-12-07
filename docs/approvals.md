# Approvals

Approvals (SDK 0.16.0+) let a launched agent ask for a decision before an operation, and let
a decider (the operator, a supervisor, an admin, or an opted-in coordinator) approve or deny
it. Part of the [SDK docs](usage.md); the broker side is described in the
[broker guide](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md).
Request ids look like `agr_` followed by 16 hex characters and are validated client-side
(`ValueError` otherwise), as are `decision` (`approve`/`deny`), `mode`
(`definition`/`auto`/`always`) and `state` (`pending`/`all`).

## Cooperative, and fail closed

Approvals are cooperative: the agent asks, and nothing is intercepted. An agent that skips
a request or misjudges its type is not stopped; only the definition's limits (files,
folders, network) are enforced.

Fail closed: only `status == "approved"` means go ahead. `pending` (still waiting),
`denied`, `expired`, `cancelled` and any raised error all mean do not do it. A 404
(`approval_not_found`, for example after a broker restart) raises like every other error;
the calls never return an HTTP status.

## The launched agent (`Participant`)

```python
req = await me.request_approval("network connections", "fetch the changelog from pypi.org")
while req["status"] == "pending":
    req = await me.wait_approval(req["request_id"], wait=30)   # long-poll, clamped to 0..30 s
if req["status"] != "approved":
    ...  # do not do it
```

Only the agent launched for the session may ask, and it may only read its own requests.

## Deciders

```python
await client.session_approvals(sid, state="pending", token=tok)  # {requests, agents}
await client.decide_approval(sid, rid, "approve", token=tok)
await client.decide_approval(sid, rid, "deny", reason="not now", token=tok)
await client.set_approval_mode(sid, launch_id, "auto", token=tok)  # definition | auto | always
```

`token=` overrides the client's account token (creator, supervisor, account or admin
credential), as for `answer_question`. A participant handle has the same calls for an
opted-in coordinator: `approvals`, `decide_approval`, `set_approval_mode`. A coordinator may
not set `auto` and never decides its own requests.
