// End-to-end check of server.mjs against an in-memory hub with the switchboard's
// agent API. Run: node plugins/switchboard-mcp/test.mjs   (exit code 0 = pass)
import http from 'node:http'
import { spawn } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import assert from 'node:assert/strict'

const TOKEN = 'test-token'
let polls = 0
const seen = []

const hub = http.createServer((req, res) => {
  let body = ''
  req.on('data', (c) => (body += c))
  req.on('end', () => {
    seen.push({ path: req.url, auth: req.headers.authorization, caller: req.headers['x-gateway-caller'] })
    const json = (code, v) => {
      res.writeHead(code, { 'content-type': 'application/json' })
      res.end(JSON.stringify(v))
    }
    if (req.headers.authorization !== `Bearer ${TOKEN}`) return json(401, { error: 'unauthorized' })
    if (req.url === '/.well-known/agent.json') {
      return json(200, { name: 'hub', peers: [{ name: 'worker', url: '/peer/worker/', channel: true, healthy: true, skills: [] }] })
    }
    if (req.url === '/peer/worker/') {
      const rpc = JSON.parse(body)
      const task = (state, text) => ({
        kind: 'task',
        id: 't-1',
        contextId: 'c-1',
        status: { state, message: { kind: 'message', role: 'agent', parts: [{ kind: 'text', text }] } },
        artifacts: state === 'completed' ? [{ artifactId: 'r', parts: [{ kind: 'text', text }] }] : [],
      })
      if (rpc.method === 'message/send') {
        if (rpc.params.message.parts[0].text === 'quick') return json(200, { jsonrpc: '2.0', id: rpc.id, result: task('completed', 'quick answer') })
        return json(200, { jsonrpc: '2.0', id: rpc.id, result: task('working', 'working…') })
      }
      if (rpc.method === 'tasks/get') {
        polls++
        return json(200, { jsonrpc: '2.0', id: rpc.id, result: polls >= 3 ? task('completed', 'step one\n\nall done') : task('working', 'step one') })
      }
      if (rpc.method === 'tasks/cancel') return json(200, { jsonrpc: '2.0', id: rpc.id, result: task('canceled', 'canceled') })
    }
    json(404, {})
  })
})
await new Promise((r) => hub.listen(0, '127.0.0.1', r))
const port = hub.address().port

const server = spawn(process.execPath, [fileURLToPath(new URL('./server.mjs', import.meta.url))], {
  env: { ...process.env, SWITCHBOARD_URL: `http://127.0.0.1:${port}`, SWITCHBOARD_TOKEN: TOKEN, SWITCHBOARD_CALLER: 'tester', SWITCHBOARD_POLL_MS: '1000' },
  stdio: ['pipe', 'pipe', 'inherit'],
})
const notifications = []
const pending = new Map()
let buf = ''
server.stdout.on('data', (d) => {
  buf += d
  let i
  while ((i = buf.indexOf('\n')) >= 0) {
    const msg = JSON.parse(buf.slice(0, i))
    buf = buf.slice(i + 1)
    if (msg.id !== undefined && pending.has(msg.id)) {
      pending.get(msg.id)(msg)
      pending.delete(msg.id)
    } else if (msg.method) notifications.push(msg)
  }
})
let nextId = 1
const call = (method, params) =>
  new Promise((resolve) => {
    const id = nextId++
    pending.set(id, resolve)
    server.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n')
  })
const tool = async (name, args = {}) => {
  const r = await call('tools/call', { name, arguments: args })
  assert.ok(!r.result.isError, `${name} failed: ${r.result.content[0].text}`)
  return JSON.parse(r.result.content[0].text)
}

try {
  const init = await call('initialize', { protocolVersion: '2026-07-28', capabilities: {}, clientInfo: { name: 't', version: '0' } })
  assert.equal(init.result.protocolVersion, '2025-06-18', 'pins a revision channels can use')
  assert.deepEqual(init.result.capabilities.experimental, { 'claude/channel': {} })
  server.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n')

  const tools = (await call('tools/list', {})).result.tools.map((t) => t.name)
  assert.deepEqual(tools, ['a2a_agents', 'a2a_send', 'a2a_task', 'a2a_cancel', 'a2a_events'])

  const agents = await tool('a2a_agents')
  assert.equal(agents[0].name, 'worker')
  assert.equal(agents[0].reachable, true)

  const quick = await tool('a2a_send', { agent: 'worker', text: 'quick' })
  assert.equal(quick.state, 'completed')
  assert.equal(quick.text, 'quick answer')
  assert.equal(quick.followed, undefined)

  const sent = await tool('a2a_send', { agent: 'worker', text: 'long job' })
  assert.equal(sent.state, 'working')
  assert.equal(sent.followed, true)

  const got = await tool('a2a_events', { waitSec: 10 })
  assert.equal(got.events.length, 1, 'one event once the task completes')
  assert.equal(got.events[0].type, 'task.completed')
  assert.equal(got.events[0].text, 'step one\n\nall done')
  assert.equal(got.stillFollowing.length, 0)

  const channel = notifications.find((n) => n.method === 'notifications/claude/channel')
  assert.ok(channel, 'a channel notification was pushed')
  assert.match(channel.params.content, /t-1 on "worker" completed/)
  assert.deepEqual(channel.params.meta, { agent: 'worker', task_id: 't-1', state: 'completed' })

  const canceled = await tool('a2a_cancel', { agent: 'worker', taskId: 't-1' })
  assert.equal(canceled.state, 'canceled')

  assert.ok(seen.every((s) => s.caller === 'tester'), 'calls carry X-Gateway-Caller')
  console.log('switchboard-mcp: all checks passed')
} finally {
  server.kill()
  hub.close()
}
