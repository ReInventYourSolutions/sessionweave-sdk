# Composed sessions

Composed sessions (SDK 0.15.0+, broker 0.38.0+) start a session from a *definition*: a
coordinator agent plus members launched on machines. Part of the [SDK docs](usage.md);
launcher and definition basics are in [machines.md](machines.md). Composition ids look like
`cmp_` followed by 16 hex characters and are validated client-side (`ValueError` otherwise).

## Operator side (`SessionWeaveClient`)

The credential is the account token (or `admin_token`, required with `owner_account_id`),
as for `create_session`. The calls that take `token=` accept the creator, account, admin or
coordinator credential.

```python
tpl = await client.definition_template("coordinator", workdir="/srv/app", runtime="claude")
comp = await client.create_composition(tpl["definition"])
cid = comp["composition_id"]  # also session_id, creator_token, supervisor_token, ...
state = await client.composition(cid, wait=30, since=0)   # long-poll
await client.my_compositions(state="live")                # live | ended | all
await client.compositions()                               # open-mode broker, no credential
report = await client.composition_report(cid)             # {text, content, seq, sha256, partial}
await client.close_composition(cid, grace_s=120)          # 30..3600: ask for a partial report first
```

Interventions: `answer_question(cid, question_id, answer=..., option=...)`,
`extend_composition(cid, add_s)`, `update_composition(cid, goal=..., expected=..., end=...)`,
`pause_composition`, `resume_composition`, `stop_member(cid, launch_id, reason=...)`,
`restart_member(cid, launch_id, task=...)`, `replace_member(cid, launch_id, launcher_key=...,
profile_id=..., task=...)` and `composition_order(cid, kind=..., target=..., message=...)`.

## Coordinator side (`Participant`)

`composition(cid)`, `deliver_report(cid, partial=False, finish=False)`,
`ask_operator(cid, text, options=..., timeout_s=...)` (answer arrives as a `composition.answer` event),
`alert_operator(cid, level, text)`, `extend`, `update_composition` (`goal` / `expected` only,
not `end`), `pause`, `resume`, `stop_member`, `restart_member`, `replace_member`, `order`.
Launching members uses `discover_agents`, `list_domains`, `launch_agent(..., launcher_key=...)`
and `launch_status`.
