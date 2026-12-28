#!/usr/bin/env node
// switchboard-mcp — an MCP server (stdio, no dependencies) for the AGENT side of
// a bacnh85/a2a-switchboard hub: list its agents, send them A2A messages, follow
// the tasks, and get told when a task completes, fails or is canceled.
//
// The hub's agent API has no event stream for callers, so this server follows
// the tasks it sent itself (tasks/get every few seconds) and turns each final
// state into an event:
//   - queued for the a2a_events tool (any MCP client, e.g. OpenCode);
//   - pushed into the Claude Code session as a channel message (a session
//     started with this plugin's channel loaded; dropped silently otherwise);
//   - sent as a standard MCP log notification.
//
// Configuration (environment):
//   SWITCHBOARD_URL     hub base URL, e.g. https://switchboard.example.com
//   SWITCHBOARD_TOKEN   bootstrap or gateway token (falls back to CC_A2A_RELAY_TOKEN)
//   SWITCHBOARD_CALLER  name the hub logs these calls under (X-Gateway-Caller)
//   SWITCHBOARD_POLL_MS how often to poll followed tasks (default 3000)

import { createInterface } from 'node:readline'

const BASE = (process.env.SWITCHBOARD_URL || '').replace(/\/+$/, '')
const TOKEN = process.env.SWITCHBOARD_TOKEN || process.env.CC_A2A_RELAY_TOKEN || ''
const CALLER = (process.env.SWITCHBOARD_CALLER || 'switchboard-mcp').slice(0, 64)
const POLL_MS = Math.max(1000, Number(process.env.SWITCHBOARD_POLL_MS) || 3000)
const FINAL = new Set(['completed', 'failed', 'canceled', 'rejected'])
const CHANNEL_CAPABILITY = 'claude/channel'
const CHANNEL_METHOD = 'notifications/claude/channel'
const PROTOCOL_VERSION = '2025-06-18'

const followed = new Map() // taskId -> { agent, contextId, state, sentAt, text }
const events = [] // undelivered events for a2a_events
let eventWaiters = [] // resolvers of a2a_events calls waiting for one

// ---------- MCP over stdio (newline-delimited JSON-RPC) ----------

function send(msg) {
  process.stdout.write(JSON.stringify(msg) + '\n')
}
const reply = (id, result) => send({ jsonrpc: '2.0', id, result })
const fail = (id, code, message) => send({ jsonrpc: '2.0', id, error: { code, message } })
const notify = (method, params) => send({ jsonrpc: '2.0', method, params })

const TOOLS = [
  {
    name: 'a2a_agents',
    description: 'List the agents on the A2A switchboard hub: name, whether it is reachable now (channel), health and skills.',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'a2a_send',
    description:
      'Send a text message to an agent on the hub (A2A message/send). Returns its answer when it comes back at once; otherwise the task id, which this server then follows and reports through a2a_events (and, in Claude Code, a channel message) when it completes, fails or is canceled.',
    inputSchema: {
      type: 'object',
      properties: {
        agent: { type: 'string', description: 'Agent name as listed by a2a_agents.' },
        text: { type: 'string', description: 'The message.' },
        contextId: { type: 'string', description: 'Optional: continue a conversation started earlier (the contextId a previous answer returned).' },
        wait: { type: 'boolean', description: 'Wait for the answer (up to ~9 min) instead of returning the task at once. Default false.' },
      },
      required: ['agent', 'text'],
      additionalProperties: false,
    },
  },
  {
    name: 'a2a_task',
    description: 'Get the current state of a task on an agent (A2A tasks/get): state and the text so far.',
    inputSchema: {
      type: 'object',
      properties: { agent: { type: 'string' }, taskId: { type: 'string' } },
      required: ['agent', 'taskId'],
      additionalProperties: false,
    },
  },
  {
    name: 'a2a_cancel',
    description: 'Cancel a task on an agent (A2A tasks/cancel).',
    inputSchema: {
      type: 'object',
      properties: { agent: { type: 'string' }, taskId: { type: 'string' } },
      required: ['agent', 'taskId'],
      additionalProperties: false,
    },
  },
  {
    name: 'a2a_events',
    description:
      'Return the events not yet delivered: tasks sent with a2a_send that completed, failed or were canceled, with their final text. With waitSec, wait up to that long (max 300) for one to arrive.',
    inputSchema: {
      type: 'object',
      properties: { waitSec: { type: 'number', description: 'Seconds to wait for an event when none is pending (0-300). Default 0.' } },
      additionalProperties: false,
    },
  },
]

async function handle(msg) {
  const { id, method, params } = msg
  if (method === 'initialize') {
    // Pinned to a revision before 2026-07-28: a channel server that negotiates
    // 2026-07-28 cannot deliver channel messages in Claude Code.
    return reply(id, {
      protocolVersion: PROTOCOL_VERSION,
      capabilities: { tools: {}, logging: {}, experimental: { [CHANNEL_CAPABILITY]: {} } },
      serverInfo: { name: 'switchboard-mcp', version: '0.1.0' },
      instructions:
        'Tools for the agents on an A2A switchboard hub. a2a_send returns an answer or a task id; a task that finishes later is reported as an event (a2a_events, or pushed into the session where supported).',
    })
  }
  if (method === 'notifications/initialized' || method?.startsWith('notifications/')) return
  if (method === 'ping') return reply(id, {})
  if (method === 'tools/list') return reply(id, { tools: TOOLS })
  if (method === 'tools/call') {
    try {
      const out = await callTool(params?.name, params?.arguments ?? {})
      return reply(id, { content: [{ type: 'text', text: typeof out === 'string' ? out : JSON.stringify(out, null, 2) }] })
    } catch (err) {
      return reply(id, { content: [{ type: 'text', text: `error: ${err?.message ?? err}` }], isError: true })
    }
  }
  if (id !== undefined) fail(id, -32601, `method not found: ${method}`)
}

// ---------- the hub's agent API ----------

function headers() {
  if (!BASE) throw new Error('SWITCHBOARD_URL is not set')
  if (!TOKEN) throw new Error('SWITCHBOARD_TOKEN (or CC_A2A_RELAY_TOKEN) is not set')
  return { authorization: `Bearer ${TOKEN}`, 'content-type': 'application/json', 'x-gateway-caller': CALLER }
}

async function rpc(agent, method, params, timeoutMs = 60_000) {
  if (!/^[A-Za-z0-9._-]{1,64}$/.test(agent || '')) throw new Error(`bad agent name: ${agent}`)
  const res = await fetch(`${BASE}/peer/${encodeURIComponent(agent)}/`, {
    method: 'POST',
    headers: headers(),
    body: JSON.stringify({ jsonrpc: '2.0', id: Date.now(), method, params }),
    signal: AbortSignal.timeout(timeoutMs),
  })
  const text = await res.text()
  let body
  try {
    body = JSON.parse(text)
  } catch {
    throw new Error(`${method} -> HTTP ${res.status}: ${text.slice(0, 200)}`)
  }
  if (body.error) throw new Error(`${method} -> ${body.error.code}: ${body.error.message}`)
  if (!res.ok) throw new Error(`${method} -> HTTP ${res.status}`)
  return body.result
}

// A task or a message result, reduced to what a caller needs.
function summarize(result) {
  const inner = result?.task ?? result?.message ?? result ?? {}
  const parts = []
  for (const a of inner.artifacts ?? []) for (const p of a.parts ?? []) if (typeof p.text === 'string') parts.push(p.text)
  if (!parts.length) for (const p of inner.status?.message?.parts ?? inner.parts ?? []) if (typeof p.text === 'string') parts.push(p.text)
  return {
    kind: inner.kind ?? (inner.status ? 'task' : 'message'),
    taskId: inner.kind === 'task' || inner.status ? inner.id : undefined,
    contextId: inner.contextId,
    state: inner.status?.state ?? (inner.kind === 'message' ? 'completed' : undefined),
    text: parts.join('\n\n'),
  }
}

async function callTool(name, args) {
  if (name === 'a2a_agents') {
    const res = await fetch(`${BASE}/.well-known/agent.json`, { headers: headers(), signal: AbortSignal.timeout(20_000) })
    if (!res.ok) throw new Error(`directory -> HTTP ${res.status}`)
    const card = await res.json()
    return (card.peers ?? []).map((p) => ({
      name: p.name,
      // The hub's own agent always answers; others need a reverse channel or a direct URL.
      reachable: p.name === 'gateway' || p.channel === true || (p.url && !String(p.url).startsWith('/peer/')),
      channel: p.channel,
      healthy: p.healthy,
      skills: (p.skills ?? []).map((s) => s?.name ?? s?.id).filter(Boolean),
    }))
  }
  if (name === 'a2a_send') {
    const message = { role: 'user', kind: 'message', messageId: `m-${Date.now()}`, parts: [{ kind: 'text', text: String(args.text ?? '') }] }
    if (args.contextId) message.contextId = String(args.contextId)
    const wait = args.wait === true
    const result = await rpc(args.agent, 'message/send', { message, configuration: { blocking: wait } }, wait ? 590_000 : 60_000)
    const s = summarize(result)
    if (s.taskId && s.state && !FINAL.has(s.state)) {
      followed.set(s.taskId, { agent: args.agent, contextId: s.contextId, state: s.state, sentAt: Date.now(), text: s.text })
      return { agent: args.agent, ...s, followed: true, note: 'Not finished yet: it will be reported as an event when it completes, fails or is canceled.' }
    }
    return { agent: args.agent, ...s }
  }
  if (name === 'a2a_task') {
    const s = summarize(await rpc(args.agent, 'tasks/get', { id: args.taskId }))
    observe(args.agent, args.taskId, s)
    return { agent: args.agent, ...s }
  }
  if (name === 'a2a_cancel') {
    const s = summarize(await rpc(args.agent, 'tasks/cancel', { id: args.taskId }))
    observe(args.agent, args.taskId, s)
    return { agent: args.agent, ...s }
  }
  if (name === 'a2a_events') {
    if (!events.length) {
      const waitSec = Math.min(300, Math.max(0, Number(args.waitSec) || 0))
      if (waitSec > 0) {
        await new Promise((resolve) => {
          const t = setTimeout(resolve, waitSec * 1000)
          eventWaiters.push(() => {
            clearTimeout(t)
            resolve()
          })
        })
      }
    }
    const out = events.splice(0, events.length)
    return { events: out, stillFollowing: [...followed.entries()].map(([taskId, f]) => ({ taskId, agent: f.agent, state: f.state })) }
  }
  throw new Error(`unknown tool: ${name}`)
}

// ---------- following tasks and emitting events ----------

function observe(agent, taskId, s) {
  const f = followed.get(taskId)
  if (!f || !s.state) return
  f.state = s.state
  f.text = s.text
  if (FINAL.has(s.state)) {
    followed.delete(taskId)
    emit({ type: `task.${s.state}`, agent, taskId, contextId: s.contextId ?? f.contextId, state: s.state, text: s.text, at: new Date().toISOString() })
  }
}

function emit(ev) {
  events.push(ev)
  if (events.length > 500) events.shift()
  const waiters = eventWaiters
  eventWaiters = []
  for (const w of waiters) w()
  const line = `A2A task ${ev.taskId} on "${ev.agent}" ${ev.state}${ev.text ? `:\n\n${ev.text}` : '.'}`
  // Claude Code: push it into the session. It is dropped silently where the
  // session did not load this server as a channel; meta keys must be
  // identifiers (letters, digits, underscores).
  notify(CHANNEL_METHOD, { content: line, meta: { agent: ev.agent, task_id: ev.taskId, state: ev.state } })
  // Any client: a standard MCP log message.
  notify('notifications/message', { level: 'info', logger: 'switchboard-mcp', data: ev })
}

let polling = false
async function pollOnce() {
  if (polling || !followed.size) return
  polling = true
  try {
    for (const [taskId, f] of [...followed.entries()]) {
      try {
        observe(f.agent, taskId, summarize(await rpc(f.agent, 'tasks/get', { id: taskId }, 20_000)))
      } catch (err) {
        // A task the agent no longer knows (it restarted) can never finish: report it.
        if (/task not found|-32001/.test(String(err?.message))) {
          followed.delete(taskId)
          emit({ type: 'task.lost', agent: f.agent, taskId, contextId: f.contextId, state: 'lost', text: 'the agent no longer knows this task (it restarted?)', at: new Date().toISOString() })
        }
      }
    }
  } finally {
    polling = false
  }
}
setInterval(() => void pollOnce(), POLL_MS).unref()

// ---------- main ----------

const rl = createInterface({ input: process.stdin })
rl.on('line', (line) => {
  if (!line.trim()) return
  let msg
  try {
    msg = JSON.parse(line)
  } catch {
    return
  }
  handle(msg).catch((err) => msg.id !== undefined && fail(msg.id, -32603, String(err?.message ?? err)))
})
rl.on('close', () => process.exit(0))
