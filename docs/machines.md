# Machines and agent definitions

Part of the [SDK docs](usage.md).


Launchers started with `--local <folder>` or `--root` accept agent definitions
deployed through the broker. In account mode only the launcher owner's account
token may deploy, browse and list processes (`/v1/me/launchers...`):

```python
machines = await client.my_launchers()                      # {"launchers": [...]}
key = machines["launchers"][0]["launcher_key"]
await client.deploy_my_definition(key, {"id": "web-obs", "domain": "ops", "role": "observer",
    "runtime": "claude", "kind": "observer", "workdir": "/srv/app"})  # {"definition_id", "revision", "state"}
page = await client.browse_my_launcher(key, "/srv", limit=50, hidden=False)
procs = await client.my_launcher_processes(key, query="nginx")
await client.remove_my_definition(key, "web-obs")
await client.forget_my_launcher(key)                        # offline machines only; returns None
```

On an open-mode broker (LAN-only trust, needs the broker's persistence DB) the
same calls without the `my_` prefix (`launchers`, `launcher`, `deploy_definition`,
`remove_definition`, `forget_launcher`, `browse_launcher`, `launcher_processes`)
use `/v1/launchers...` and never send a credential, even when an account token
is configured. Observers on a `--root` machine may set `observer_as_root: true`
in the definition. Relay errors surface as `SessionWeaveError` with `code`:
`launcher_offline` (409), `launcher_timeout` (504), `launcher_bad_reply` (502),
`path_not_found` (404), `definition_in_use` / `definition_limit` (409),
`definitions_unavailable` (503), `launcher_not_found` (404).

