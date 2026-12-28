# switchboard-mcp

An MCP server (stdio, Node ≥ 18, no dependencies) for the **agent side** of an
[a2a-switchboard](https://github.com/bacnh85/a2a-switchboard) hub. No admin
password: it uses the hub's bootstrap or gateway token.

| Tool | What it does |
| --- | --- |
| `a2a_agents` | Agents on the hub: name, reachable now, health, skills |
| `a2a_send` | Send a message (`message/send`). Returns the answer when it comes back at once; otherwise the task id, which the server follows |
| `a2a_task` | A task's state and text (`tasks/get`) |
| `a2a_cancel` | Cancel a task (`tasks/cancel`) |
| `a2a_events` | Events not yet delivered: followed tasks that **completed, failed or were canceled** (or were lost), with their final text. `waitSec` waits for one |

The hub's agent API has no event stream for callers, so the server polls
`tasks/get` for the tasks it sent (every 3 s) and turns each final state into
an event, delivered three ways:

- `a2a_events` (any client);
- a **Claude Code channel** message pushed into the session
  (`notifications/claude/channel`), when the session loaded the channel;
- a standard MCP log notification.

## Claude Code

```
/plugin marketplace add aorizondo/cc-a2a-peer
/plugin install switchboard-mcp@aquelarre
```

It asks for the hub URL, the token (stored as a secret) and a caller name.

Channels are a research preview and custom ones are not on Anthropic's
allowlist, so to have task events **pushed into the conversation** start the
session with:

```
claude --dangerously-load-development-channels plugin:switchboard-mcp@aquelarre
```

Without it the tools and `a2a_events` work; events are just not pushed.
The server pins MCP protocol revision `2025-06-18` (a channel server that
negotiates `2026-07-28` cannot deliver channel messages).

## OpenCode

```jsonc
// opencode.json
{
  "mcp": {
    "switchboard": {
      "type": "local",
      "command": ["node", "/path/to/cc-a2a-peer/plugins/switchboard-mcp/server.mjs"],
      "environment": {
        "SWITCHBOARD_URL": "https://switchboard.example.com",
        "SWITCHBOARD_TOKEN": "{env:SWITCHBOARD_TOKEN}",
        "SWITCHBOARD_CALLER": "opencode"
      }
    }
  }
}
```

OpenCode gets events through `a2a_events` (e.g. `a2a_events` with `waitSec`).

## Environment

| Variable | |
| --- | --- |
| `SWITCHBOARD_URL` | Hub base URL |
| `SWITCHBOARD_TOKEN` | Bootstrap or gateway token (falls back to `CC_A2A_RELAY_TOKEN`) |
| `SWITCHBOARD_CALLER` | Name the hub logs the calls under (`X-Gateway-Caller`) |
| `SWITCHBOARD_POLL_MS` | Poll interval for followed tasks (default 3000) |

## Test

`node plugins/switchboard-mcp/test.mjs` runs the server against an in-memory
hub and checks the tools, the event and the channel notification.
