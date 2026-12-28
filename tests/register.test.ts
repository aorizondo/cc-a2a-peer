import { describe, expect, mock, test } from 'claude-code/testing'
import type { On } from 'claude-code'

const BASE = 'https://hub.test'
const BOOT = 'boot-token'
const OPTIONS = { relayUrl: BASE, peerName: 'p1', connectOn: 'start' }
const KEY = `caller:${BASE}|p1`

type Call = { method: string; path: string; auth: string }

// An in-memory hub with the switchboard's rules (bacnh85/a2a-switchboard
// src/peers.rs): a shared-token POST on a name that holds a caller_token is
// 409; PATCH, DELETE and the channel take only the peer's own caller_token.
function fakeHub(on: On, peers: Record<string, string> = {}, frames = '') {
  const calls: Call[] = []
  const logs: string[] = []
  const responses: any[] = []
  const toasts: string[] = []
  const submitted: string[] = []
  let minted = 0
  const reply = (status: number, body: unknown = {}) => ({
    value: { status, ok: status >= 200 && status < 300, headers: {}, text: JSON.stringify(body) },
  })

  on('agent.register', () => ({ value: { agent: 'cc-a2a-peer:runner' } }))
  on('ui.log', (_, e) => {
    logs.push(e.text)
    return { value: undefined }
  })
  on('ui.toast', (_, e) => {
    toasts.push(e.text)
    return { value: undefined }
  })
  on('ui.status', () => ({ value: undefined }))
  on('session.start', (_, e) => ({ cwd: e.cwd }))
  on('session.id', () => ({ value: 'me' }))
  on('prompt.submit', (_, e) => {
    submitted.push(e.text)
    return { text: e.text }
  })
  on('session.end', (_, e) => ({ sessionId: e.sessionId }))
  on('http.fetch', (_, e) => {
    const u = new URL(e.url)
    const method = e.init?.method ?? 'GET'
    const auth = String(e.init?.headers?.authorization ?? '').replace(/^Bearer /, '')
    calls.push({ method, path: u.pathname, auth })
    const body = e.init?.body ? JSON.parse(String(e.init.body)) : {}

    if (u.pathname.startsWith('/channel/response/')) {
      responses.push(JSON.parse(atob(body.body_b64)))
      return reply(200)
    }
    if (u.pathname === '/register' && method === 'POST') {
      if (auth !== BOOT) return reply(401)
      if (peers[body.name]) return reply(409, { error: 'peer name already registered by another identity' })
      const ct = `ct-${++minted}`
      peers[body.name] = ct
      return reply(201, { status: 'registered', peer: body.name, state: 'accepted', caller_token: ct })
    }
    if (u.pathname === '/register' && method === 'PATCH') {
      if (!Object.values(peers).includes(auth)) return reply(401)
      return peers[body.name] === auth ? reply(200, { status: 'updated' }) : reply(409)
    }
    if (u.pathname === '/register' && method === 'DELETE') {
      const name = u.searchParams.get('name') ?? ''
      if (!Object.values(peers).includes(auth)) return reply(401)
      if (peers[name] !== auth) return reply(404)
      delete peers[name]
      return reply(200, { status: 'deregistered' })
    }
    if (u.pathname === '/channel') {
      const name = u.searchParams.get('name') ?? ''
      if (!peers[name] || peers[name] !== auth) return reply(401, { error: 'unauthorized' })
      // The stream ends right away, as the ~9 min cap would end it.
      return { value: { status: 200, ok: true, headers: {}, text: 'event: hello\ndata: secret\n\n' + frames } }
    }
    return reply(404)
  })
  return { calls, logs, peers, responses, toasts, submitted }
}

// The plugin's own store, in memory, so a test can read what the plugin kept.
function memStore(on: On, entries: Record<string, unknown> = {}) {
  const map = new Map<string, unknown>(Object.entries(entries))
  on('store.get', (_, e) => ({ value: map.get(e.key) }))
  on('store.set', (_, e) => {
    map.set(e.key, e.value)
    return { value: undefined }
  })
  on('store.delete', (_, e) => {
    map.delete(e.key)
    return { value: undefined }
  })
  on('store.keys', () => ({ value: [...map.keys()] }))
  return map
}

const start = ($: any) => $.session.start({ cwd: '/', surface: 'terminal', isInteractive: true })
const runCmd = ($: any, args: string): Promise<{ text?: string }> => $.command.run({ command: 'a2a-peer', args })
const posts = (calls: Call[]) => calls.filter((c) => c.method === 'POST' && c.path === '/register')
const channels = (calls: Call[]) => calls.filter((c) => c.path === '/channel')

describe('registration', () => {
  test('reconnecting keeps the identity instead of re-POSTing into a 409', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const store = memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()
    // Three channel drops and reconnects.
    for (let i = 0; i < 3; i++) await clock.advance(1000)

    expect(posts(hub.calls).length).toBe(1)
    expect(hub.calls.filter((c) => c.method === 'PATCH').every((c) => c.auth === 'ct-1')).toBe(true)
    expect(channels(hub.calls).length).toBeGreaterThan(1)
    expect(channels(hub.calls).every((c) => c.auth === 'ct-1')).toBe(true)
    expect(hub.logs.some((l) => l.includes('409'))).toBe(false)
  })

  test('an identity stored by an earlier session is reused', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const store = memStore(on, { [KEY]: 'ct-old' })
    const clock = mock.clock(on)
    const hub = fakeHub(on, { p1: 'ct-old' })

    await start($)
    await clock.settle()

    expect(posts(hub.calls).length).toBe(0)
    expect(channels(hub.calls)[0]?.auth).toBe('ct-old')
  })

  test('a stored identity the hub no longer knows registers afresh', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const store = memStore(on, { [KEY]: 'ct-stale' })
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()

    expect(posts(hub.calls).length).toBe(1)
    expect(channels(hub.calls)[0]?.auth).toBe('ct-1')
    expect((store.get(KEY) as any)?.token).toBe('ct-1')
  })

  test('without the token it says so once and stops', { options: OPTIONS }, async ($, on) => {
    mock.env(on, {})
    const store = memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()
    await clock.advance(60_000)

    expect(hub.calls.length).toBe(0)
    expect(hub.logs.filter((l) => l.includes('CC_A2A_RELAY_TOKEN is not set')).length).toBe(1)
  })

  test('a name held by another identity is reported, not hidden', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const store = memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on, { p1: 'someone-else' })

    await start($)
    await clock.settle()
    await clock.advance(5000)

    expect(channels(hub.calls).length).toBe(0)
    // Logged once, though it retried.
    expect(hub.logs.filter((l) => l.includes('held by another identity')).length).toBe(1)
    expect(posts(hub.calls).length).toBeGreaterThan(1)
  })
})

describe('session end', () => {
  test('exiting deregisters with the caller token and forgets it', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const store = memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()
    await $.session.end({ reason: 'prompt_input_exit', sessionId: 's1', resume: {} as any })

    const del = hub.calls.find((c) => c.method === 'DELETE')
    expect(del?.auth).toBe('ct-1')
    expect(hub.peers.p1).toBeUndefined()
    expect(store.get(KEY)).toBeUndefined()
  })

  test('/clear keeps the peer registered', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const store = memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()
    await $.session.end({ reason: 'clear', sessionId: 's1', resume: {} as any })

    expect(hub.calls.some((c) => c.method === 'DELETE')).toBe(false)
    expect(hub.peers.p1).toBe('ct-1')
  })
})

describe('/a2a-peer command', () => {
  const withCommand = (on: On) => on('command.register', () => ({ value: { command: 'a2a-peer' } }))

  test('status says what is missing', { options: OPTIONS }, async ($, on) => {
    mock.env(on, {})
    memStore(on)
    const clock = mock.clock(on)
    fakeHub(on)
    withCommand(on)

    await start($)
    await clock.settle()
    const { text } = await runCmd($, '')

    expect(text).toContain('stopped')
    expect(text).toContain('CC_A2A_RELAY_TOKEN: NOT SET')
  })

  test('connect after a stop registers and opens the channel', { options: OPTIONS }, async ($, on) => {
    const env: Record<string, string> = {}
    on('env.get', (_, e) => ({ value: env[e.name] }))
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)
    withCommand(on)

    await start($)
    await clock.settle()
    expect(hub.calls.length).toBe(0)

    env.CC_A2A_RELAY_TOKEN = BOOT
    await runCmd($, 'connect')
    await clock.settle()

    expect(posts(hub.calls).length).toBe(1)
    expect(channels(hub.calls)[0]?.auth).toBe('ct-1')
  })

  test('disconnect deregisters and stops reconnecting', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)
    withCommand(on)

    await start($)
    await clock.settle()
    const { text } = await runCmd($, 'disconnect')
    const before = hub.calls.length
    await clock.advance(10_000)

    expect(text).toContain('deregistered')
    expect(hub.peers.p1).toBeUndefined()
    expect(hub.calls.length).toBe(before)
  })
})

describe('message/send', () => {
  // One request frame on the channel, as the hub delivers it. (A test hook on
  // agent.spawn cannot start a real subagent, so the wait-for-the-answer path
  // is covered by the live run in the README, not here.)
  const sendFrame = (config?: object) => {
    const rpc = { jsonrpc: '2.0', id: 7, method: 'message/send', params: { message: { parts: [{ kind: 'text', text: 'hola' }] }, ...(config ? { configuration: config } : {}) } }
    return `event: request\ndata: ${JSON.stringify({ id: 'r1', method: 'POST', path: '/', body_b64: btoa(JSON.stringify(rpc)) })}\n\n`
  }

  test('a failed spawn answers at once, without waiting out the limit', { options: { ...OPTIONS, runIn: 'subagent' } }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on, {}, sendFrame())
    on('agent.spawn', () => ({ deny: 'no agents here' }))

    await start($)
    await clock.settle()

    expect(hub.responses[0]?.result?.status?.state).toBe('failed')
    // This session is told about the task too.
    expect(hub.toasts.some((t) => t.startsWith('A2A task received: hola'))).toBe(true)
    expect(hub.toasts.some((t) => t.startsWith('A2A task failed'))).toBe(true)
  })

  test('blocking: false answers working at once', { options: { ...OPTIONS, runIn: 'subagent' } }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on, {}, sendFrame({ blocking: false }))
    on('agent.spawn', () => ({ model: 'haiku', agentId: 'a1' }))

    await start($)
    await clock.settle()

    expect(hub.responses[0]?.result?.status?.state).toBe('working')
  })
})

describe('who holds the name on this machine', () => {
  test('a background (spare) session connects on its first prompt, not at start', { options: { relayUrl: BASE, peerName: 'p1' } }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT, CLAUDE_CODE_SESSION_KIND: 'bg' })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()
    expect(hub.calls.length).toBe(0)

    await ($ as any).prompt.submit({ text: 'hi' })
    await clock.settle()
    expect(posts(hub.calls).length).toBe(1)
    expect(channels(hub.calls)[0]?.auth).toBe('ct-1')
  })

  test('a name another live session holds is left alone', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const clock = mock.clock(on, { now: 1_000_000 })
    memStore(on, { [KEY]: { token: 'ct-other', sessionId: 'other', beatAt: 1_000_000 - 30_000 } })
    const hub = fakeHub(on, { p1: 'ct-other' })

    await start($)
    await clock.settle()
    await clock.advance(5000)

    expect(hub.calls.length).toBe(0)
    expect(hub.logs.filter((l) => l.includes('in use by another session on this machine')).length).toBe(1)
  })

  test('a lease left by a session that died is taken over', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const clock = mock.clock(on, { now: 1_000_000 })
    const store = memStore(on, { [KEY]: { token: 'ct-dead', sessionId: 'other', beatAt: 1_000_000 - 600_000 } })
    const hub = fakeHub(on, { p1: 'ct-dead' })

    await start($)
    await clock.settle()

    expect(posts(hub.calls).length).toBe(0)
    expect(channels(hub.calls)[0]?.auth).toBe('ct-dead')
    expect((store.get(KEY) as any)?.sessionId).toBe('me')
  })

  test('the holder renews its lease', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    const clock = mock.clock(on, { now: 1_000_000 })
    const store = memStore(on)
    fakeHub(on)

    await start($)
    await clock.settle()
    const first = (store.get(KEY) as any)?.beatAt
    await clock.advance(61_000)

    expect((store.get(KEY) as any)?.beatAt).toBeGreaterThan(first)
  })
})

describe('peer name', () => {
  test('CC_A2A_PEER_NAME wins over the option', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT, CC_A2A_PEER_NAME: 'custom' })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()

    expect(Object.keys(hub.peers)).toEqual(['custom'])
    expect(hub.calls.find((c) => c.path === '/channel')).toBeTruthy()
  })

  test('{session} becomes the session short id', { options: { ...OPTIONS, peerName: 'cloud-{session}' } }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()

    // fakeHub answers $.session.id() with "me".
    expect(Object.keys(hub.peers)).toEqual(['cloud-me'])
  })
})

describe('plugin reload', () => {
  // $.state in memory, shared like the host's: what copies of one session see.
  function memState(on: On, initial: Record<string, unknown> = {}) {
    const map = new Map<string, unknown>(Object.entries(initial))
    on('state.get', (_, e) => {
      const k = `${(e as any).plugin}.${(e as any).key}`
      return { value: { value: map.get(k), version: map.has(k) ? 1 : 0 } }
    })
    on('state.set', (_, e) => {
      map.set(`${(e as any).plugin}.${(e as any).key}`, (e as any).value)
      return { value: { isSet: true, version: 1 } }
    })
    return map
  }

  test('after a reload of a connected copy, the new copy connects at once', { options: { relayUrl: BASE, peerName: 'p1' } }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const state = memState(on, { 'cc-a2a-peer.generation': 1, 'cc-a2a-peer.active': true })
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()

    expect(state.get('cc-a2a-peer.generation')).toBe(2)
    expect(channels(hub.calls).length).toBeGreaterThan(0)
  })

  test('a reload inside an idle (spare) session does not connect it', { options: { relayUrl: BASE, peerName: 'p1' } }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT, CLAUDE_CODE_SESSION_KIND: 'bg' })
    memStore(on)
    memState(on, { 'cc-a2a-peer.generation': 1 })
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()

    expect(hub.calls.length).toBe(0)
  })

  test('a copy replaced by a newer one closes its channel and stops', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const state = memState(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()
    expect(state.get('cc-a2a-peer.generation')).toBe(1)

    state.set('cc-a2a-peer.generation', 2) // a reload loaded a newer copy
    const before = hub.calls.length
    await clock.advance(10_000)

    expect(hub.calls.length).toBe(before)
    expect(hub.calls.some((c) => c.method === 'DELETE')).toBe(false)
  })
})

describe('a process with no session', () => {
  test('when the runner cannot be spawned here, it leaves the hub', { options: { ...OPTIONS, runIn: 'subagent' } }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const rpc = { jsonrpc: '2.0', id: 7, method: 'message/send', params: { message: { parts: [{ kind: 'text', text: 'hola' }] }, configuration: { blocking: false } } }
    const frame = `event: request\ndata: ${JSON.stringify({ id: 'r1', method: 'POST', path: '/', body_b64: btoa(JSON.stringify(rpc)) })}\n\n`
    const hub = fakeHub(on, {}, frame)
    on('agent.spawn', () => ({ deny: '$.tool.call is not available in this mode: no session is bound in this process' }))

    await start($)
    await clock.settle()
    const before = hub.calls.length
    await clock.advance(10_000)

    expect(hub.calls.some((c) => c.method === 'DELETE' && c.auth === 'ct-1')).toBe(true)
    expect(hub.peers.p1).toBeUndefined()
    expect(hub.calls.filter((c) => c.method !== 'DELETE').length).toBeLessThanOrEqual(before)
  })
})

describe('requests in the main conversation (default)', () => {
  test('a request becomes a main turn and its answer goes back', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const rpc = { jsonrpc: '2.0', id: 7, method: 'message/send', params: { message: { parts: [{ kind: 'text', text: 'Reply PONG' }] } } }
    const frame = `event: request\ndata: ${JSON.stringify({ id: 'r1', method: 'POST', path: '/', body_b64: btoa(JSON.stringify(rpc)) })}\n\n`
    const hub = fakeHub(on, {}, frame)
    on('turn.start', (_, e) => ({ turnId: e.turnId }))
    on('turn.complete', (_, e) => ({ text: (e as any).answer }) as any)

    await start($)
    await clock.settle()

    // The request went to the main conversation, marked with its task.
    const text = hub.submitted[0] ?? ''
    expect(text).toContain('Reply PONG')
    const taskId = /\(A2A task (t-\d+-\d+)\)/.exec(text)?.[1]
    expect(taskId).toBeTruthy()
    expect(hub.responses.length).toBe(0) // still waiting for the turn

    const t = $ as any
    await t.turn.start({ text, turnId: 'T1' })
    await t.turn.complete({ turnId: 'T1', answer: 'PONG', durationMs: 5, isAborted: false, reason: 'answer', category: null, explanation: null })
    await clock.settle()

    expect(hub.responses[0]?.result?.status?.state).toBe('completed')
    expect(hub.responses[0]?.result?.artifacts?.[0]?.parts?.[0]?.text).toBe('PONG')
  })

  test('a turn that is not an A2A request is left alone', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)
    on('turn.start', (_, e) => ({ turnId: e.turnId }))
    on('turn.complete', (_, e) => ({ text: (e as any).answer }) as any)

    await start($)
    await clock.settle()
    const t = $ as any
    await t.turn.start({ text: 'the person typed this', turnId: 'T9' })
    await t.turn.complete({ turnId: 'T9', answer: 'hi', durationMs: 5, isAborted: false, reason: 'answer', category: null, explanation: null })

    expect(hub.responses.length).toBe(0)
    expect(hub.toasts.length).toBe(0)
  })
})

describe('connectOn auto', () => {
  test('an interactive session connects as it starts', { options: { relayUrl: BASE, peerName: 'p1' } }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on)

    await start($)
    await clock.settle()

    expect(posts(hub.calls).length).toBe(1)
    expect(channels(hub.calls)[0]?.auth).toBe('ct-1')
  })
})

describe("the hub's task inbox", () => {
  const frameOf = (rpc: object) => `event: request\ndata: ${JSON.stringify({ id: 'r1', method: 'POST', path: '/', body_b64: btoa(JSON.stringify(rpc)) })}\n\n`

  test('tasks/cancel of a task from an earlier session answers canceled', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on, {}, frameOf({ jsonrpc: '2.0', id: 3, method: 'tasks/cancel', params: { id: 't-old-1' } }))

    await start($)
    await clock.settle()

    expect(hub.responses[0]?.result?.id).toBe('t-old-1')
    expect(hub.responses[0]?.result?.status?.state).toBe('canceled')
  })

  test('a task answered working is reported to the hub when it ends', { options: OPTIONS }, async ($, on) => {
    mock.env(on, { CC_A2A_RELAY_TOKEN: BOOT })
    memStore(on)
    const clock = mock.clock(on)
    const hub = fakeHub(on, {}, frameOf({ jsonrpc: '2.0', id: 7, method: 'message/send', params: { message: { parts: [{ kind: 'text', text: 'long job' }] }, configuration: { blocking: false } } }))
    on('turn.start', (_, e) => ({ turnId: e.turnId }))
    on('turn.complete', (_, e) => ({ text: (e as any).answer }) as any)

    await start($)
    await clock.settle()
    expect(hub.responses[0]?.result?.status?.state).toBe('working')

    const text = hub.submitted[0] ?? ''
    const t = $ as any
    await t.turn.start({ text, turnId: 'T1' })
    await t.turn.complete({ turnId: 'T1', answer: 'done', durationMs: 5, isAborted: false, reason: 'answer', category: null, explanation: null })
    await clock.settle()

    const poll = hub.calls.find((c) => c.method === 'POST' && c.path === '/peer/p1/')
    expect(poll?.auth).toBe('ct-1')
  })
})
