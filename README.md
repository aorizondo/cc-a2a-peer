# cc-a2a-peer

Makes the **running** Claude Code session a callable **A2A agent**, by dialing
**out** to a switchboard-style relay (reverse channel). No open ports, so it
works inside a cloud VM with no inbound IP. Each incoming A2A request is handled
by a subagent spawned **in this session** — no second CLI, no Docker, no extra
heavy process.

> The same marketplace also has **switchboard-mcp** (`plugins/switchboard-mcp`):
> MCP tools to call the hub's agents and get told when their tasks finish.

## How it works

1. On session start it registers a hidden `runner` agent type and opens the
   relay's reverse channel (`GET /channel?name=…`, Bearer token, SSE).
2. On each `request` envelope it decodes the A2A JSON-RPC `message/send`,
   spawns the `runner` subagent with the text, waits for its `turn.complete`,
   and posts the answer back (`POST /channel/response/{id}`).
3. Reconnects with backoff; `$.http.stream` caps at ~10 min per connection.

Wire format ported from `bacnh85/pi-extensions` `ChannelClient`.

## Config

- **`relayUrl`** (plugin option) — relay base URL. Ships with a localhost
  default for testing, so it must be set to the real hub (`/config`, or the
  plugin's options in settings). The real private host is **not** committed here.
- **`CC_A2A_RELAY_TOKEN`** (environment variable) — the hub's **bootstrap**
  token (peer auto-accepted) or **gateway** token (peer pending until an admin
  accepts it in the hub's Peers page). Used only for the first registration.
  In a cloud environment set it as an environment variable / secret.
- **`peerName`** (plugin option) — name in the relay directory / Agent Card.
  Must be unique per concurrently running session. `{session}` in it becomes
  the session's short id (`cloud-{session}` → `cloud-1a2b3c4d`), so parallel
  cloud sessions each get their own name. The **`CC_A2A_PEER_NAME`**
  environment variable, when set, overrides the option.
- **`runIn`** (plugin option) — `main` (default) or `subagent`: where requests
  run (see below).
- **`connectOn`** (plugin option) — `auto` (default): connect as the session
  starts, except in a background session (`CLAUDE_CODE_SESSION_KIND=bg`), which
  connects on its first prompt. The daemon's **pre-started background sessions**
  (`bg-spare` processes) boot fully but never get a prompt, so they never take
  the name; interactive, headless and scheduled cloud sessions connect at once.
  `start` / `first-prompt` force either way. `/a2a-peer connect` connects at any time.

## Where requests run, answers and progress

- **`runIn: main`** (default): each A2A request becomes a **turn of the main
  conversation** (`$.prompt.submit`), the session that holds the scheduled
  task's instructions and context. It keeps the session busy, so a scheduled
  run does not end mid-request, and the conversation continues naturally from
  one request to the next. A request that arrives while the session is busy
  waits for it to be idle.
- **`runIn: subagent`**: a `runner` subagent handles each request; requests with
  the same `contextId` (or none, as the switchboard chat sends) continue the
  same conversation by forking the last runner. `/a2a-peer reset` starts afresh.
- The answer carries **every message written along the way** (the interim
  updates between tool calls, from `turn.step`) and the final one, in order.
- `message/send` waits for the answer: up to 50 s by default (under the
  switchboard chat's 60 s), up to 540 s with `configuration.blocking: true`,
  not at all with `blocking: false`. Past that it answers `working` with the
  updates so far, and `tasks/get` polls it.
- The hub's **task inbox** learns a task's state only from traffic it routes.
  When a task that answered `working` ends, the plugin asks about it itself
  (`tasks/get` through `/peer/<name>/`), so the inbox shows it finished.
  `tasks/cancel` is supported: a known task becomes `canceled`; an unknown one
  (from an earlier session) answers `canceled`, so the panel's Cancel clears
  stale entries.
- The switchboard's reverse channel carries one answer per request, so updates
  reach the caller with the answer (or each `tasks/get`), not live.

## Identity and reconnects

On its first registration the hub returns a per-peer `caller_token` (shown
only once). The plugin keeps it in its own store (`$.store`, per hub + peer
name) and uses it from then on:

- Every reconnect (the channel stream ends after ~9 min) refreshes the entry
  with `PATCH /register` + `caller_token`. It never re-POSTs with the shared
  token, which the hub answers with `409` once the name holds a caller token.
- A later session or a plugin reload on the same machine reuses the stored
  identity. If the hub no longer knows it (peer deleted), it registers afresh.
- The stored identity is a **lease** (`token`, holding `sessionId`, `beatAt`)
  the holder renews every 60 s. Another session on the same machine with the
  same `peerName` leaves it alone while it is fresh (it logs "in use by another
  session on this machine"), and takes it over once it is older than 3 min
  (its holder died). Two sessions never share one identity.
- **Plugin reloads** (`/reload-plugins`, an update) start a new copy and tell
  the old one nothing, so each copy records a generation in `$.state`: the old
  copy sees the newer one on its next channel frame (keep-alives come every
  ~15 s) and closes its channel; the new copy connects at once and takes over
  the identity through the lease — only when the copy it replaced was
  connected, so a reload inside an idle spare session leaves it idle.
- A process with no session to run an agent in (an unclaimed spare) that
  receives a task answers it failed and leaves the hub, freeing the name.
- On exit the plugin deregisters (`DELETE /register`) so the name is free for
  the next session. `/clear` keeps the peer registered (the process goes on).

## Command

The plugin registers on its own at session start. `/a2a-peer` drives it by hand:

- `/a2a-peer` or `/a2a-peer status` — hub, name, whether the token is set, whether
  an identity is held, the state (`registering`, `connected`, `retrying`,
  `stopped`) and the last message.
- `/a2a-peer connect` — (re)start after a stop, re-reading `CC_A2A_RELAY_TOKEN`.
- `/a2a-peer disconnect` — close the channel and deregister from the hub.

## Troubleshooting

Run `/a2a-peer status` first. The plugin also logs to the session
(`[cc-a2a-peer] …`), each message once:

| Log | Meaning |
| --- | --- |
| `stopped: CC_A2A_RELAY_TOKEN is not set` | Set the variable and start a new session. |
| `stopped: the hub rejected CC_A2A_RELAY_TOKEN (401)` | Use the hub's current bootstrap/gateway token (Settings). |
| `peer name "…" is in use by another session on this machine` | Another open session (or a pre-started background one, with `connectOn: start`) holds it: close it, or set another `peerName`. |
| `peer name "…" is held by another identity (409)` | An earlier session kept the name: delete it in the hub's Peers page, or set another `peerName`. It retries on its own. |
| `registered "…" as pending` | Gateway token: accept the peer in the hub's Peers page. |
| `channel error: GET /channel -> 403 …` | Usually still pending; it retries until accepted. |
| `stopped: peer "…" is revoked` | An admin revoked it; restore it in the hub. |
| `/a2a-peer` is unknown | The plugin is not loaded in this session (install/enable it, then start a new session). |
| state `retrying`, hub `http://127.0.0.1:8080` | `relayUrl` still has the localhost default: set the hub URL. |

## Install (account plugin → syncs to cloud sessions)

```
/plugin marketplace add <owner>/cc-a2a-peer
/plugin install cc-a2a-peer@aquelarre
```

Enabled on the account, it syncs into cloud sessions automatically
(`CLAUDE_CODE_SYNC_PLUGINS`), so scheduled-task sessions get it with no
per-session step.

## Status

- [x] Type-check with the engine's types (`tsc`, strict).
- [x] Registration, reconnect, stored identity, 409/401 handling and
      deregistration covered by `tests/register.test.ts` against an in-memory
      hub with the switchboard's rules (`claude plugin test .`).
- [x] Live run in a real Claude Code session (2.1.352, `--plugin-dir`) against
      a local hub speaking the switchboard contract: register → channel →
      `message/send` (task `working`) → runner subagent → `tasks/get`
      (`completed`) → `DELETE /register` on exit.
- [ ] Confirm the A2A 1.0 result shape `a2a-cli` expects (message vs task).
- [ ] Live test against the deployed switchboard.
- [ ] Verify the background loop survives session idle and keeps the cloud VM
      awake (the one open feasibility question).
