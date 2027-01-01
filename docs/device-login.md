# Device login and the saved broker

A machine is connected to an account by opening a link and approving it: no token is
copied by hand. Needs broker 0.42.0+ (SDK 0.18.0+); `info()` then answers
`capabilities.device_login`.

## Connecting a machine

```python
import asyncio
from sessionweave_client import SessionWeaveClient

async with SessionWeaveClient("https://broker.example", account_token="") as client:
    req = await client.start_device_login(hostname="build-box", os="linux")
    if req["status"] == "pending" and req["verification_url"]:
        print("Open and approve:", req["verification_url"])
    elif req["status"] == "pending":
        print("Ask the administrator to approve the code", req["user_code"])
    while True:
        r = await client.collect_device_login(req["device_code"])
        if r["status"] != "pending":
            break
        await asyncio.sleep(r["interval"])
    if r["status"] == "approved":
        token = r["token"]   # secret, handed over once: save it now
```

`start_device_login` and `collect_device_login` send no credential, even when the client
has a token. `device_code` is a secret of the requesting machine; `user_code` is what the
approver types. `r["status"]` ends as `approved`, `denied` or `expired`.

The optional texts are `label`, `hostname`, `os`, `runtime` and `account_name` (used only
by a broker without a login page that activates accounts automatically).

## Approving

With an account token that has `remote_owner` (the Cockpit's), for its own account:

```python
who = await client.lookup_device_login(user_code)    # label, hostname, os, runtime, ip, ...
await client.approve_device_login(user_code, label="build box")
await client.deny_device_login(user_code)
```

The relay administrator passes the admin token and names the account:

```python
await client.admin_device_logins(admin_token)        # {"requests": [...]}, pending only
await client.admin_approve_device_login(admin_token, user_code, account_id)
await client.admin_deny_device_login(admin_token, user_code)
```

Errors are `SessionWeaveError` with the broker's `code`: `device_login_not_found`,
`device_login_decided`, `device_login_limit`, `device_login_failed`, `account_not_active`,
`account_token_limit`, `rate_limited`, `permission_forbidden`, among others.

## The saved file

`~/.sessionweave/remote/config.json` holds `{"broker_url", "account_token"}`. It should be
readable by its owner only (directories 0700, file 0600). The SDK reads it and does not
write it.

```python
from sessionweave_client import load_saved_config, same_broker

saved = load_saved_config()   # None if missing, unreadable, not JSON or incomplete
client = SessionWeaveClient.from_saved()
```

`from_saved()` takes `SW_URL` (a trailing `/mcp` removed), else the saved broker, else the
default broker, and accepts the constructor's other arguments.

### Which token is used

1. An explicit `account_token`, `""` included: the file is not read.
2. Else `SW_ACCOUNT_TOKEN`, whatever the broker.
3. Else the saved token, **only** if the client's `base_url` is the broker it was saved for.

So a client created without an explicit token may now send the saved token to the broker
it was saved for; `account_token=""` turns that off.

`same_broker(a, b)` compares scheme, host (any case), effective port and the path after
removing trailing `/` and then one trailing `/mcp`. `http` and `https` differ, and a URL
that is not http(s) matches nothing.
