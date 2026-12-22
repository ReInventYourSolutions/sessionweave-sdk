# Remote sessions

Remote sessions (SDK 0.17.0+, broker 0.40.0+) are Claude Code, opencode and pi conversations
that their SessionWeave plugin registered with the broker under an ID such as `rs-server-a`.
The account owner follows and drives them with an account token. Part of the
[SDK docs](usage.md); the broker side (IDs, limits, events, plugins) is in
[§20 of the broker guide](https://github.com/ReInventYourSolutions/sessionweave-broker/blob/main/docs/guide/README.md#20-remote-session-control).

IDs look like `rs-` followed by 1-32 lower-case letters, digits or `-` (not starting or
ending with `-`) and are validated client-side: anything else raises `ValueError` before a
request. All calls need the client's `account_token`.

```python
client = SessionWeaveClient(base_url=url, account_token=token)

listed = await client.remote_sessions()          # {"remote_sessions": [{remote_session_id, runtime, machine, online, ...}]}

await client.remote_send("rs-server-a", "run the tests")   # {"message_id"}; a message from the Cockpit with a remote_owner token

seq = 0
while True:                                       # follow the conversation
    page = await client.remote_transcript("rs-server-a", after=seq, wait=25)   # long-poll, wait clamped to 0..30 s
    for entry in page["entries"]:                 # {seq, role: user|assistant|tool|note, text, ts_ms, origin?}
        print(entry["role"], entry["text"])
    seq = page["seq"]

await client.remote_rename("rs-server-a", "db")                    # the old ID is freed at once
pending = await client.remote_permissions("rs-db")                 # {"permissions": [...]}
await client.remote_permission_answer("rs-db", "req_1", "allow")   # allow | deny
```

`remote_send(rsid, text, from_rsid="rs-mine")` sends on behalf of one of your own active
remote sessions: the target sees it as coming from that session (with a `remote_owner` token
the origin is still the owner's Cockpit). Any other token (an agent's) cannot send as the
owner: its message goes out as a peer and `from_rsid` is required, naming a remote session
that same token registered, else `permission_forbidden` (403).

## Who may do what

A token with `remote_owner` (the Cockpit's) controls every remote session of the account. Any
other account token controls only the sessions it registered, and can only list the others and
message them as a peer. So `remote_rename`, `remote_transcript` and `remote_permissions` work with
a `remote_owner` token or with the token that registered that session; any other account token gets
`permission_forbidden` (403). `remote_sessions` works with every account token, and
`remote_permission_answer` only with `remote_owner`. After a token rotation the new token cannot
act for sessions the old one registered until the plugin registers again (restart or resume). Revoking the registering token or disabling the account ends its remote sessions at once (reasons `token_revoked`, `account_disabled`); an expired token does within about 35 seconds.

## Errors

The calls raise like every other SDK call, never returning an HTTP status. An unknown,
foreign or ended ID is always the same `remote_session_not_found` (404). A target whose plugin
is offline, or that was registered `inbound: false` (outbound-only: it accepts no messages),
gives `remote_session_unreachable` (409). A second answer to a permission gives
`permission_answered` (409); one nobody answered in time (broker `SW_REMOTE_PERMISSION_TTL_S`, default 10 minutes) or that newer prompts pushed out gives `permission_expired` (409). Only a token with the `remote_owner` capability (the owner's, the Cockpit's) may answer permissions; any other is `permission_forbidden` (403). The relay admin mints such a token (`admin_create_account_token(..., remote_owner=True)`, CLI `token-create --remote-owner`); a token that has it can mint more (`create_my_token(..., remote_owner=True)`); an agent's token cannot. Other codes: `remote_session_id_taken`,
`remote_session_id_invalid`, `rate_limited` (30 messages a minute), `payload_too_large`
(16 KiB).

Transcript text is written by another agent and may contain control characters or
instructions: treat it as data, and escape it before printing it to a terminal.
