# Version history

SemVer. `0.x` while the API is still settling. Authentication is
token-based: join tokens, secret participant tokens, supervisor and
creator tokens (see "Credentials" in [usage.md](usage.md)). Broker accounts add an optional
account token for creating and managing sessions; it does not change the
participant surface.

| SDK | Broker | What's in it |
|-----|-------|--------------|
| 0.1.0 | 0.7.0 – 0.9.3 | Initial release: `SessionWeaveClient` + `Participant`, REST + WS event stream, typed exceptions |
| 0.2.0 | 0.10.0+        | `Participant.leave(feedback=…)` for the structured exit report |
| 0.3.0 | 0.13.2+        | `Participant.wait_for_event(names=, timeout_seconds=)` long-poll primitive; `WaitForEventResult`; four new typed exceptions |
| 0.4.0 | 0.15.0+        | `Participant.relay_epoch` exposed for cold-start vs restart distinction |
| 0.5.0 | 0.16.0+        | Persistence (`ttl` / `until_deleted`), `creator_token` flow, `get_events`, `session_delete`, `command_id` idempotency |
| 0.6.0 | 0.17.0+        | `create_session(creator_id=…)` echo + firehose creator-token auth |
| 0.7.0 | 0.17.3+        | `Participant.wait_for_event()` now extends the per-call httpx read timeout to `timeout_seconds + 10` so the connection survives the server-side budget — eliminates the spurious `httpx.ReadTimeout` per turn that you'd otherwise paper over with a relay-side cancellation (relay 0.17.3 also added that safety net via HTTP `499 client_disconnect`, so the cleanup is correct either way). |
| 0.8.0 | 0.28.0+        | Join tokens, secret participant tokens, credential minting (`creator_token`, supervisor tokens), token-authenticated reads; `join_link` refuses a mismatched relay host. BREAKING: no session-id or participant_id authentication |
| 0.9.0 | 0.29.0+        | `post_order` (note/halt/continue/redirect) and `remove_participant`; `Participant.reply_to_note`; typed errors for paused and removed participants (`participant_paused`, `participant_removed`) |
| 0.10.0 | 0.30.0+       | `post_order` accepts `undo` (message required); `Participant.reply_to_note(..., outcome=…)` structured undo outcome (status done/partial/impossible, undone, not_reversible) |
| 0.11.0 | 0.31.0+       | Accounts: `account_token` / `SW_ACCOUNT_TOKEN`, `create_session(owner_account_id=…)`, `me`, `my_tokens`, `create_my_token`, `revoke_my_token`, `my_sessions`, and `admin_*` account administration |
| 0.11.1 | 0.31.0+       | `SessionWeaveClient(transport=…, ws_connect=…)`: inject the httpx transport and the WebSocket connector (address-pinning embedders such as the Cockpit) |
| 0.12.0 | 0.33.0+       | Token networks (`network_policy`, `approved_networks`), network approvals, account events (`my_events`, `admin_account_events`) |
| 0.13.0 | 0.34.0+       | Agent launchers: `Participant.discover_agents`, `list_domains`, `launch_agent`, `launch_status` (the session coordinator; the REST routes also take the creator/admin credential), `SessionWeaveClient.set_coordinator` |
| 0.14.0 | 0.36.0+       | Machines and agent definitions: `my_launchers`, `my_launcher`, `deploy_my_definition`, `remove_my_definition`, `forget_my_launcher`, `browse_my_launcher`, `my_launcher_processes` (account) and the open-mode twins `launchers`, `launcher`, `deploy_definition`, `remove_definition`, `forget_launcher`, `browse_launcher`, `launcher_processes`; every id placed in a URL path (launcher, account, token, approval, note, launch, session ids) that is empty, only dots (`.`, `..`) or contains `/` raises `ValueError` before any request |
| 0.15.0 | 0.38.0+       | Composed sessions: `create_composition`, `composition` (long-poll `wait`/`since`), `my_compositions`, `compositions`, `composition_report`, `close_composition(grace_s=)`, `definition_template`, operator interventions (`answer_question`, `extend_composition`, `update_composition`, `pause_composition`, `resume_composition`, `stop_member`, `restart_member`, `replace_member`, `composition_order`); `Participant.composition`, `deliver_report`, `ask_operator`, `alert_operator`, `extend`, `update_composition`, `pause`, `resume`, `stop_member`, `restart_member`, `replace_member`, `order`; `launch_agent(launcher_key=…)`; composition ids are validated client-side (`cmp_` + 16 hex) |
| 0.16.0 | 0.39.0+       | Approvals: `Participant.request_approval`, `wait_approval`, `approvals`, `decide_approval`, `set_approval_mode`; `SessionWeaveClient.session_approvals`, `decide_approval`, `set_approval_mode`; approval request ids are validated client-side (`agr_` + 16 hex) |
| 0.17.0 | 0.40.0+       | Remote sessions: `SessionWeaveClient.remote_sessions`, `remote_send(rsid, text, from_rsid=)`, `remote_rename`, `remote_transcript(after=, wait=)`, `remote_permissions`, `remote_permission_answer`; remote session ids are validated client-side (`rs-<name>`) |
| 0.18.0 | 0.42.0+ for device login | Device login: `start_device_login`, `collect_device_login` (no credential), `lookup_device_login`, `approve_device_login`, `deny_device_login`, `admin_device_logins`, `admin_approve_device_login`, `admin_deny_device_login`; the machine's saved file: `SessionWeaveClient.from_saved`, `load_saved_config`, `SavedConfig`, `same_broker`. CHANGED: a client without an explicit `account_token` or `SW_ACCOUNT_TOKEN` now sends the saved token to the broker it was saved for (`account_token=""` turns that off) |
