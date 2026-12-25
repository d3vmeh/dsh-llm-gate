import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Config, FinishFirstGate, apply } from '../src/index.js'

beforeEach(() => { vi.useFakeTimers() })
afterEach(() => { vi.useRealTimers() })
const tick = () => vi.advanceTimersByTimeAsync(0)

/** Parents: c1 and c2 belong to M, g1 and g2 to c1. O is another chat. */
const PARENTS = { c1: 'M', c2: 'M', g1: 'c1', g2: 'c1', d1: 'O' }
function setup(options = {}) {
  const parents = { ...PARENTS }
  const running = new Set()
  const gate = new FinishFirstGate({ maxConcurrent: 1, ...options }, { running, parentOf: (id) => parents[id] })
  const order = []
  const releases = {}
  const errors = []
  /** A request that shows up in `order` once it gets a slot. */
  const ask = (key, signal) => {
    running.add(key)
    return gate.acquire(signal, key).then((release) => { order.push(key); releases[key] = release }, (e) => { errors.push(`${key} ${e.code ?? e.message}`) })
  }
  const end = async (key) => { releases[key](); await tick() }
  const idle = async (key) => { running.delete(key); gate.drain(); await tick() }
  const over = async (key) => { await idle(key); await vi.advanceTimersByTimeAsync(1000) }
  return { over, gate, running, parents, order, releases, errors, ask, end, idle }
}

describe('FinishFirstGate', () => {
  it('keeps the slot for a conversation while it runs a tool', async () => {
    const t = setup()
    t.ask('M'); t.ask('O'); await tick()
    await t.end('M')
    expect(t.order).toEqual(['M'])
    t.ask('M'); await tick()
    expect(t.order).toEqual(['M', 'M'])
    await t.end('M'); await t.over('M')
    expect(t.order).toEqual(['M', 'M', 'O'])
  })
  it('runs the subagents one after the other, then the main chat, then other chats', async () => {
    const t = setup()
    t.ask('M'); t.ask('O'); await tick()
    t.ask('M'); t.ask('c1'); t.ask('c2'); await t.end('M')
    expect(t.order).toEqual(['M', 'c1'])
    await t.end('c1'); t.ask('c1'); await tick()
    await t.end('c1'); await t.idle('c1')
    expect(t.order).toEqual(['M', 'c1', 'c1', 'c2'])
    await t.end('c2'); await t.idle('c2')
    expect(t.order.at(-1)).toBe('M')
    await t.end('M'); await t.over('M')
    expect(t.order).toEqual(['M', 'c1', 'c1', 'c2', 'M', 'O'])
  })
  it('finishes a nested subagent and its siblings before going back up', async () => {
    const t = setup()
    t.ask('c1'); await tick()
    for (const k of ['M', 'c2', 'c1', 'g1', 'g2']) t.ask(k)
    for (const k of ['c1', 'g1', 'g2']) { await t.end(k); if (k !== 'c1') await t.idle(k) }
    await t.end('c1'); await t.idle('c1')
    await t.end('c2'); await t.idle('c2')
    expect(t.order).toEqual(['c1', 'g1', 'g2', 'c1', 'c2', 'M'])
  })
  it('waits a moment for the main chat to wake up after its last subagent', async () => {
    const t = setup()
    t.ask('c1'); t.ask('O'); await tick()
    await t.end('c1'); await t.idle('c1')
    expect(t.order).toEqual(['c1'])
    t.ask('M'); await tick()
    expect(t.order).toEqual(['c1', 'M'])
  })
  it('still knows the main chat when dsh closes the subagent right away (dsh 0.1)', async () => {
    const t = setup()
    t.ask('M'); await tick(); t.ask('c1'); t.ask('O'); await t.end('M')
    await t.end('c1'); delete t.parents.c1; await t.idle('c1')
    await vi.advanceTimersByTimeAsync(5000)
    expect(t.order).toEqual(['M', 'c1'])
    t.ask('M'); await tick()
    expect(t.order).toEqual(['M', 'c1', 'M'])
  })
  it('lets the next chat in when the main chat does not wake up', async () => {
    const t = setup()
    t.ask('c1'); t.ask('O'); await tick()
    await t.end('c1'); await t.idle('c1')
    await vi.advanceTimersByTimeAsync(1000)
    expect(t.order).toEqual(['c1', 'O'])
  })
  it('gives the slot away after maxHoldMs without a request, and the chat waits its turn again', async () => {
    const t = setup({ maxHoldMs: 5000 })
    t.ask('M'); t.ask('O'); await tick()
    await t.end('M')
    await vi.advanceTimersByTimeAsync(4999)
    expect(t.order).toEqual(['M'])
    await vi.advanceTimersByTimeAsync(1)
    expect(t.order).toEqual(['M', 'O'])
    t.ask('M'); await t.end('O')
    expect(t.order).toEqual(['M', 'O'])
    await t.over('O')
    expect(t.order).toEqual(['M', 'O', 'M'])
  })
  it('holds 30 seconds by default, counted from the last reply', async () => {
    const t = setup()
    t.ask('M'); await tick(); await t.end('M')
    await vi.advanceTimersByTimeAsync(29000)
    t.ask('O'); await tick()
    expect(t.order).toEqual(['M'])
    await vi.advanceTimersByTimeAsync(1000)
    expect(t.order).toEqual(['M', 'O'])
  })
  it('does not hold for a chat that is done, or for a request without a chat', async () => {
    const t = setup()
    t.ask('M'); await tick(); await t.end('M'); await t.over('M')
    t.ask('O'); await tick()
    expect(t.order).toEqual(['M', 'O'])
    await t.end('O'); await t.over('O')
    const release = await t.gate.acquire(undefined, undefined)
    t.ask('M'); await tick()
    release(); await tick()
    expect(t.order).toEqual(['M', 'O', 'M'])
  })
  it('keeps one slot per conversation with two slots', async () => {
    const t = setup({ maxConcurrent: 2 })
    t.ask('M'); t.ask('O'); t.ask('X'); await tick()
    expect(t.order).toEqual(['M', 'O'])
    await t.end('M'); await t.end('O')
    expect(t.order).toEqual(['M', 'O'])
    t.ask('O'); await tick()
    expect(t.order).toEqual(['M', 'O', 'O'])
    await t.over('M')
    expect(t.order).toEqual(['M', 'O', 'O', 'X'])
    expect(t.gate.slots.size).toBe(2)
  })
  it('starts another chat with its waiting subagent', async () => {
    const t = setup()
    t.ask('M'); await tick()
    t.ask('O'); t.ask('d1'); await t.end('M'); await t.over('M')
    expect(t.order).toEqual(['M', 'd1'])
  })
  it('does not reserve a second slot for a chat that already has one', async () => {
    const t = setup({ maxConcurrent: 2 })
    t.ask('M'); await tick(); const reply = t.releases.M
    t.ask('M'); await tick()                 // its title request
    t.ask('O'); await t.end('M')
    expect(t.order).toEqual(['M', 'M', 'O'])
    reply(); await tick()
    expect(t.gate.slots.size).toBe(2)
    const u = setup({ maxConcurrent: 2 })
    u.running.add('M'); u.ask('c1'); u.ask('c2'); u.ask('O'); await tick()
    await u.end('c1'); await u.idle('c1')    // M waits for c2, which has the other slot
    expect(u.order).toEqual(['c1', 'c2', 'O'])
  })
  it('does not keep a slot next to the one its other subagent uses', async () => {
    const t = setup({ maxConcurrent: 2, maxHoldMs: 5000 })
    t.ask('c1'); t.ask('c2'); t.ask('O'); await tick()   // M is done and not working
    await t.end('c1'); await t.idle('c1')
    expect(t.order).toEqual(['c1', 'c2', 'O'])
  })
  it('keeps one slot when both of its slots are free', async () => {
    const t = setup({ maxConcurrent: 2 })
    t.ask('M'); await tick(); const reply = t.releases.M
    t.ask('M'); await tick(); await t.end('M'); reply(); await tick()
    t.ask('O'); t.ask('X'); await tick()
    expect(t.order).toEqual(['M', 'M', 'O'])
  })
  it('gives a slot that was kept too long to the same chat first', async () => {
    const t = setup({ maxHoldMs: 5000 })
    t.running.add('M'); t.ask('c1'); await tick()
    t.ask('O'); t.ask('M'); t.ask('c2'); await t.end('c1')
    await vi.advanceTimersByTimeAsync(5000)
    expect(t.order).toEqual(['c1', 'c2'])
  })
  it('keeps the slot when a stopped chat goes straight on with the next message', async () => {
    const t = setup()
    t.ask('M'); await tick(); t.ask('O')
    await t.end('M'); await t.idle('M')
    t.ask('M'); await tick()
    expect(t.order).toEqual(['M', 'M'])
  })
  it('counts the moment after a subagent from when it stopped working', async () => {
    const t = setup()
    t.ask('c1'); t.ask('O'); await tick(); await t.end('c1')
    await vi.advanceTimersByTimeAsync(8000)
    await t.idle('c1'); await vi.advanceTimersByTimeAsync(999)
    expect(t.order).toEqual(['c1'])
    t.ask('M'); await tick()
    expect(t.order).toEqual(['c1', 'M'])
  })
  it('can keep a slot without a limit, without a busy loop', async () => {
    for (const maxHoldMs of [1e10, Infinity]) {
      const t = setup({ maxHoldMs })
      const drain = vi.spyOn(t.gate, 'drain')
      t.ask('M'); t.ask('O'); await tick(); await t.end('M')
      const before = drain.mock.calls.length
      await vi.advanceTimersByTimeAsync(3600000)
      expect(drain.mock.calls.length).toBe(before)
      expect(t.order).toEqual(['M'])
      t.gate.open(); await tick()
    }
  })
  it('drops a stopped request and moves on', async () => {
    const t = setup()
    const stop = new AbortController()
    t.ask('M'); await tick()
    t.ask('O', stop.signal); t.ask('X')
    stop.abort(new Error('stopped')); await tick()
    await t.end('M'); await t.over('M')
    expect(t.order).toEqual(['M', 'X'])
    expect(t.errors).toEqual(['O stopped'])
  })
  it('keeps maxQueued and queueTimeoutMs', async () => {
    const t = setup({ maxQueued: 1, queueTimeoutMs: 2000 })
    t.ask('M'); t.ask('O'); t.ask('X'); await tick()
    expect(t.errors).toEqual(['X QUEUE_FULL'])
    await vi.advanceTimersByTimeAsync(2000)
    expect(t.errors).toEqual(['X QUEUE_FULL', 'O QUEUE_TIMEOUT'])
    expect(t.gate.depth).toBe(0)
  })
  it('leaves no timer behind when nobody waits or the plugin stops', async () => {
    const t = setup()
    t.ask('M'); await tick(); await t.end('M')
    expect(vi.getTimerCount()).toBe(0)
    t.ask('O'); await tick()
    expect(vi.getTimerCount()).toBe(1)
    t.gate.open(); await tick()
    expect(vi.getTimerCount()).toBe(0)
    expect(t.order).toEqual(['M', 'O'])
  })
  it('applies a lowered maxConcurrent as soon as a slot is not in use, also to a chat that is not done', async () => {
    const t = setup({ maxConcurrent: 2 })
    t.ask('A'); t.ask('B'); await tick()
    await t.end('A')                      // A runs a tool and would get its slot back
    t.gate.configure({ maxConcurrent: 1 })
    t.ask('A'); await tick()
    expect([...t.gate.slots].filter((slot) => slot.busy)).toHaveLength(1)
    expect(t.order).toEqual(['A', 'B'])
    await t.end('B'); await t.over('B')
    expect(t.order).toEqual(['A', 'B', 'A'])
  })
  it('with two slots, keeps the one that was used last when the other is about to run out', async () => {
    // c2's reply ended at 0 s and it sits in a 31 s tool. c1's reply ends at 29 s and c1 is done.
    const t = setup({ maxConcurrent: 2, maxHoldMs: 30000 })
    t.running.add('M')
    t.ask('c1'); t.ask('c2'); await tick()
    await t.end('c2')
    await vi.advanceTimersByTimeAsync(29000)
    await t.end('c1'); await t.idle('c1')
    t.ask('O'); t.ask('P'); await tick()
    await vi.advanceTimersByTimeAsync(2000)
    expect(t.order.slice(2)).toEqual(['O'])        // P does not take the slot the family used 2 s ago
    t.ask('c2'); await tick()
    expect(t.order.slice(2)).toEqual(['O', 'c2'])
  })
  it('keeps one of two slots that were last used at the same moment', async () => {
    const t = setup({ maxConcurrent: 2, maxHoldMs: 30000 })
    t.running.add('M')
    t.ask('c1'); t.ask('c2'); await tick()
    t.releases.c1(); t.releases.c2(); await tick()   // both replies end in the same instant
    await t.idle('c1'); await t.idle('c2')
    t.ask('O'); t.ask('P'); await tick()
    expect(t.order.slice(2)).toEqual(['O'])
  })
  it('gives up the slot of a chat that is done before the slot of one that is working, when maxConcurrent is lowered', async () => {
    const t = setup({ maxConcurrent: 2, maxHoldMs: 30000 })
    t.ask('M'); t.ask('O'); await tick()
    await t.end('M')                                  // M is in a tool
    await vi.advanceTimersByTimeAsync(5000)
    await t.end('O'); await t.over('O')               // O is done; its slot is the one used last
    t.gate.configure({ maxConcurrent: 1, maxHoldMs: 30000 })
    t.ask('P'); await tick()
    expect(t.order).toEqual(['M', 'O'])               // P waits: the one slot left is M's
    t.ask('M'); await tick()
    expect(t.order).toEqual(['M', 'O', 'M'])
  })
  it('leaves no timer behind when the last waiting request gives up', async () => {
    const t = setup({ maxHoldMs: 30000 })
    const stop = new AbortController()
    t.ask('M'); await tick(); await t.end('M')
    t.ask('O', stop.signal); await tick()
    expect(vi.getTimerCount()).toBe(1)
    stop.abort(new Error('stopped')); await tick()
    expect(vi.getTimerCount()).toBe(0)
  })
  it('with two slots, keeps one for a chat whose other slot has gone stale', async () => {
    // c1 and c2 are subagents of M and each have a slot. c2's reply ended long ago and it sits in a slow tool.
    const t = setup({ maxConcurrent: 2, maxHoldMs: 30000 })
    t.running.add('M')
    t.ask('c1'); t.ask('c2'); await tick()
    await t.end('c2')
    await vi.advanceTimersByTimeAsync(25000)
    await t.end('c1')
    await vi.advanceTimersByTimeAsync(10000)
    await t.idle('c1')          // c1 is done, M goes on in a moment: its family used the server 10 s ago
    t.ask('O'); t.ask('P'); await tick()
    t.ask('M'); await tick()
    expect(t.order.slice(2)).toEqual(['O', 'M'])   // one slot went to another chat, the other stayed with M
  })
})

describe('finishFirst in the plugin', () => {
  function plugin(options) {
    const on = {}
    const headers = { c1: { origin: 'subagent', parentSession: 'M' }, fork: { origin: 'user', parentSession: 'M' } }
    const ctx = {
      on: (n, fn) => { on[n] = fn }, effect: () => {}, logger: { info: vi.fn(), exporter: () => {} },
      get: (n) => (n === 'sessions' ? { get: (id) => ({ header: headers[id] ?? {} }) } : undefined),
    }
    apply(ctx, Config({ providers: { p: { maxConcurrent: 1, ...options } } }))
    const order = []
    const status = (id, value) => on['agent/status']?.({ status: 'running', agent: { id, status: value } })   // the agent itself is the truth
    const request = async (sessionId) => { for await (const c of on['llm/stream']({ provider: 'p', sessionId }, async function* () { order.push(sessionId); await new Promise((r) => setTimeout(r, 10)); yield { type: 'finish' } })) void c }
    return { ctx, on, order, status, request }
  }
  const spawn = async (p) => {
    p.status('M', 'running'); const first = p.request('M'); await tick()
    p.status('O', 'running'); p.request('O')
    p.status('c1', 'running'); p.request('c1')
    await vi.advanceTimersByTimeAsync(10); await first
  }
  it('is off by default, and then the order is first come, first served', async () => {
    expect(Config({ providers: { p: { maxConcurrent: 1 } } }).providers.p.finishFirst).toBeFalsy()
    const p = plugin({})
    await spawn(p)
    expect(p.order).toEqual(['M', 'O'])
  })
  it('follows agent status and the subagent header', async () => {
    const p = plugin({ finishFirst: true })
    await spawn(p)
    expect(p.order).toEqual(['M', 'c1'])
    await vi.advanceTimersByTimeAsync(10)
    p.status('c1', 'idle'); await tick()
    expect(p.order).toEqual(['M', 'c1'])
    p.status('M', 'idle'); await vi.advanceTimersByTimeAsync(1000)
    expect(p.order).toEqual(['M', 'c1', 'O'])
  })
  it('treats a fork the user made as its own chat', async () => {
    const p = plugin({ finishFirst: true })
    p.status('M', 'running'); p.request('M'); await tick()
    p.status('fork', 'running'); p.request('fork')
    await vi.advanceTimersByTimeAsync(10)
    expect(p.order).toEqual(['M'])
  })
  it('forgets a closed session', async () => {
    const p = plugin({ finishFirst: true })
    p.status('M', 'running'); p.request('M'); await tick()
    p.request('O'); await vi.advanceTimersByTimeAsync(10)
    p.on['session/disposed']({ id: 'M' }); await vi.advanceTimersByTimeAsync(1000)
    expect(p.order).toEqual(['M', 'O'])
  })
})
