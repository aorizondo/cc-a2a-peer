# cc-a2a-peer

Makes the **running** Claude Code session a callable **A2A agent**, by dialing
**out** to a switchboard-style relay (reverse channel). No open ports, so it
works inside a cloud VM with no inbound IP. Each incoming A2A request is handled
by a subagent spawned **in this session** — no second CLI, no Docker, no extra
heavy process.

## How it works

1. On session start it registers a hidden `runner` agent type and opens the
   relay's reverse channel (`GET /channel?name=…`, Bearer token, SSE).
2. On each `request` envelope it decodes the A2A JSON-RPC `message/send`,
   spawns the `runner` subagent with the text, waits for its `turn.complete`,
   and posts the answer back (`POST /channel/response/{id}`).
3. Reconnects with backoff; `$.http.stream` caps at ~10 min per connection.

Wire format ported from `bacnh85/pi-extensions` `ChannelClient`.

## Config

- **`relayUrl`** — relay base URL. Ships with a localhost default for testing;
  set the real hub via `/config` or a per-environment value. The real private
  host is **not** committed here.
- **`relayToken`** — Bearer token, marked secret (hidden from `/config`). In a
  cloud environment set it as an environment variable / network secret.
- **`peerName`** — name in the relay directory / Agent Card.

## Install (account plugin → syncs to cloud sessions)

```
/plugin marketplace add <owner>/cc-a2a-peer
/plugin install cc-a2a-peer@aquelarre
```

Enabled on the account, it syncs into cloud sessions automatically
(`CLAUDE_CODE_SYNC_PLUGINS`), so scheduled-task sessions get it with no
per-session step.

## Status — first draft, not yet verified

- [ ] Type-check with the laid types (`tsc -p`).
- [ ] Confirm the A2A 1.0 result shape `a2a-cli` expects (message vs task).
- [ ] Live test against a deployed relay (register → request → response).
- [ ] Verify the background loop survives session idle and keeps the cloud VM
      awake (the one open feasibility question).
