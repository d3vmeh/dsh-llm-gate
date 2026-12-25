import { describe, expect, it, vi } from 'vitest'
import { Config, Gate, GateError, apply } from '../src/index.js'

const tick = () => new Promise((resolve) => setTimeout(resolve, 0))

function fakeCtx() {
  const listeners = {}
  const disposers = []
  const ctx = {
    on: (event, callback) => { listeners[event] = callback },
    effect: (setup) => { disposers.push(setup()) },
    get: () => undefined,
    logger: { info: vi.fn(), exporter: vi.fn() },
  }
  return { ctx, listeners, dispose: () => disposers.forEach((d) => d()) }
}

/** Drive one gated call: a controllable fake `next()` plus a consumer that collects chunks. */
function call(listener, options, { consume = true } = {}) {
  let started = false
  let resolveStarted
  let finish
  let fail
  const whenStarted = new Promise((r) => { resolveStarted = r })
  const body = new Promise((res, rej) => { finish = res; fail = rej })
  async function* next() {
    started = true
    resolveStarted()
    yield { type: 'start' }
    await body
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
  const iterator = listener(options, next)[Symbol.asyncIterator]()
  const chunks = []
  const done = consume
    ? (async () => { for (let r = await iterator.next(); !r.done; r = await iterator.next()) chunks.push(r.value); return chunks })()
    : undefined
  return { get started() { return started }, whenStarted, finish, fail, iterator, chunks, done }
}

describe('Gate', () => {
  it('dispatches immediately while under capacity, queues FIFO beyond it', async () => {
    const gate = new Gate({ maxConcurrent: 1 })
    const releaseA = await gate.acquire()
    let bStarted = false
    let cStarted = false
    const b = gate.acquire().then((r) => { bStarted = true; return r })
    const c = gate.acquire().then((r) => { cStarted = true; return r })
    await tick()
    expect(bStarted).toBe(false)
    expect(gate.depth).toBe(2)
    releaseA()
    const releaseB = await b
    expect(bStarted).toBe(true)
    expect(cStarted).toBe(false)
    releaseB()
    const releaseC = await c
    expect(cStarted).toBe(true)
    releaseC()
    expect(gate.active).toBe(0)
  })

  it('allows maxConcurrent holders at once', async () => {
    const gate = new Gate({ maxConcurrent: 2 })
    const a = await gate.acquire()
    const b = await gate.acquire()
    let cStarted = false
    const c = gate.acquire().then((r) => { cStarted = true; return r })
    await tick()
    expect(cStarted).toBe(false)
    a()
    await c
    expect(cStarted).toBe(true)
    b()
  })

  it('release is idempotent', async () => {
    const gate = new Gate({ maxConcurrent: 1 })
    const release = await gate.acquire()
    release()
    release()
    expect(gate.active).toBe(0)
  })

  it('removes an aborted waiter from the queue without dispatching it', async () => {
    const gate = new Gate({ maxConcurrent: 1 })
    const releaseA = await gate.acquire()
    const controller = new AbortController()
    const b = gate.acquire(controller.signal)
    let cStarted = false
    const c = gate.acquire().then((r) => { cStarted = true; return r })
    controller.abort(new Error('user cancelled'))
    await expect(b).rejects.toThrow('user cancelled')
    expect(gate.depth).toBe(1)
    releaseA()
    await c
    expect(cStarted).toBe(true)
  })

  it('rejects immediately when already aborted', async () => {
    const gate = new Gate({ maxConcurrent: 1 })
    const controller = new AbortController()
    controller.abort(new Error('early'))
    await expect(gate.acquire(controller.signal)).rejects.toThrow('early')
    expect(gate.active).toBe(0)
  })

  it('fails with QUEUE_FULL when maxQueued is reached', async () => {
    const gate = new Gate({ maxConcurrent: 1, maxQueued: 1 })
    await gate.acquire()
    gate.acquire()
    const error = await gate.acquire().catch((e) => e)
    expect(error).toBeInstanceOf(GateError)
    expect(error.code).toBe('QUEUE_FULL')
    expect(gate.depth).toBe(1)
  })

  it('fails with QUEUE_TIMEOUT after queueTimeoutMs', async () => {
    vi.useFakeTimers()
    try {
      const gate = new Gate({ maxConcurrent: 1, queueTimeoutMs: 1000 })
      const releaseA = await gate.acquire()
      const b = gate.acquire().catch((e) => e)
      await vi.advanceTimersByTimeAsync(1000)
      const error = await b
      expect(error.code).toBe('QUEUE_TIMEOUT')
      expect(gate.depth).toBe(0)
      releaseA()
      expect(gate.active).toBe(0)
    } finally {
      vi.useRealTimers()
    }
  })

  it('open lets every waiter through, for a provider that is no longer gated', async () => {
    const gate = new Gate({ maxConcurrent: 1, queueTimeoutMs: 50 })
    await gate.acquire()
    const b = gate.acquire()
    const c = gate.acquire()
    gate.open()
    expect(typeof await b).toBe('function')
    expect(typeof await c).toBe('function')
    expect(gate.depth).toBe(0)
  })

  it('takes new limits while requests wait', async () => {
    const gate = new Gate({ maxConcurrent: 1 })
    await gate.acquire()
    let started = 0
    gate.acquire().then(() => { started += 1 }); gate.acquire().then(() => { started += 1 })
    await tick()
    gate.configure({ maxConcurrent: 2 })
    await tick()
    expect([started, gate.active, gate.depth]).toEqual([1, 2, 1])
  })

  it('gives a request that already waits the new queueTimeoutMs, counted from when it began to wait', async () => {
    const gate = new Gate({ maxConcurrent: 1, queueTimeoutMs: 60 })
    const release = await gate.acquire()
    let outcome = 'waiting'
    const b = gate.acquire().then(() => { outcome = 'granted' }, (e) => { outcome = e.code })
    gate.configure({ maxConcurrent: 1, queueTimeoutMs: 100000 })
    await new Promise((r) => setTimeout(r, 120))
    expect(outcome).toBe('waiting')
    gate.configure({ maxConcurrent: 1, queueTimeoutMs: 130 })   // 120 ms of it are already over
    await new Promise((r) => setTimeout(r, 40))
    expect(outcome).toBe('QUEUE_TIMEOUT')
    release(); await b
  })

  it('does not time out at once with a queueTimeoutMs that is longer than a timer can be', async () => {
    const gate = new Gate({ maxConcurrent: 1, queueTimeoutMs: 9999999999 })
    const release = await gate.acquire()
    let outcome = 'waiting'
    const b = gate.acquire().then(() => { outcome = 'granted' }, (e) => { outcome = e.code })
    await new Promise((r) => setTimeout(r, 30))
    expect(outcome).toBe('waiting')
    release(); await b
    expect(outcome).toBe('granted')
  })

  it('drain skips a waiter whose signal aborted before it was reached', async () => {
    const gate = new Gate({ maxConcurrent: 1 })
    const releaseA = await gate.acquire()
    const controller = new AbortController()
    controller.signal.addEventListener('abort', () => releaseA())
    const b = gate.acquire(controller.signal).catch((e) => e)
    let cStarted = false
    const c = gate.acquire().then((r) => { cStarted = true; return r })
    controller.abort(new Error('cancel'))
    expect(await b).toMatchObject({ message: 'cancel' })
    await c
    expect(cStarted).toBe(true)
    expect(gate.active).toBe(1)
  })

  it('clears the queue timer when a waiter is dispatched', async () => {
    vi.useFakeTimers()
    try {
      const gate = new Gate({ maxConcurrent: 1, queueTimeoutMs: 1000 })
      const releaseA = await gate.acquire()
      const b = gate.acquire()
      expect(vi.getTimerCount()).toBe(1)
      releaseA()
      await b
      expect(vi.getTimerCount()).toBe(0)
    } finally {
      vi.useRealTimers()
    }
  })
})

describe('llm/stream listener', () => {
  const setup = (providers = { p: { maxConcurrent: 1 } }) => {
    const f = fakeCtx()
    apply(f.ctx, { providers })
    return { ...f, listener: f.listeners['llm/stream'] }
  }

  it('passes unlisted providers straight through', async () => {
    const { listener } = setup()
    const a = call(listener, { provider: 'other' })
    await a.whenStarted
    a.finish()
    expect(await a.done).toEqual([{ type: 'start' }, { type: 'finish', reason: { kind: 'stop' } }])
  })

  it('starts the second request only after the first stream ends', async () => {
    const { listener } = setup()
    const a = call(listener, { provider: 'p' })
    const b = call(listener, { provider: 'p' })
    await a.whenStarted
    await tick()
    expect(b.started).toBe(false)
    a.finish()
    await a.done
    await b.whenStarted
    b.finish()
    await b.done
  })

  it('releases the slot when the active stream throws', async () => {
    const { listener } = setup()
    const a = call(listener, { provider: 'p' })
    const b = call(listener, { provider: 'p' })
    await a.whenStarted
    a.fail(new Error('provider exploded'))
    await expect(a.done).rejects.toThrow('provider exploded')
    await b.whenStarted
    b.finish()
    await b.done
  })

  it('releases the slot when the consumer stops early', async () => {
    const { listener } = setup()
    const a = call(listener, { provider: 'p' }, { consume: false })
    await a.iterator.next()
    const b = call(listener, { provider: 'p' })
    await tick()
    expect(b.started).toBe(false)
    await a.iterator.return()
    await b.whenStarted
    b.finish()
    await b.done
  })

  it('yields an aborted finish when cancelled while queued, without dispatching', async () => {
    const { listener } = setup()
    const a = call(listener, { provider: 'p' })
    const controller = new AbortController()
    const b = call(listener, { provider: 'p', signal: controller.signal })
    await a.whenStarted
    controller.abort(new Error('user cancelled'))
    expect(await b.done).toEqual([
      { type: 'finish', reason: { kind: 'aborted', failure: { message: 'user cancelled', code: 'ABORTED' } } },
    ])
    expect(b.started).toBe(false)
    a.finish()
    await a.done
  })

  it('yields an error finish with QUEUE_FULL', async () => {
    const { listener } = setup({ p: { maxConcurrent: 1, maxQueued: 0 } })
    const a = call(listener, { provider: 'p' })
    await a.whenStarted
    const b = call(listener, { provider: 'p' })
    expect(await b.done).toEqual([
      { type: 'finish', reason: { kind: 'error', failure: { message: 'queue full (0 waiting)', code: 'QUEUE_FULL' } } },
    ])
    a.finish()
    await a.done
  })

  it('keeps its queue and its count when dsh restarts the plugin, as it does for a settings change', async () => {
    const root = {}   // the dsh host, which stays while the plugin comes and goes. dsh 0.3 hands it out under a symbol.
    const start = (providers) => { const f = fakeCtx(); f.ctx[Symbol.for('cordis.root')] = root; apply(f.ctx, { providers }); return f }
    const first = start({ p: { maxConcurrent: 1 } })
    const a = call(first.listeners['llm/stream'], { provider: 'p' })
    const b = call(first.listeners['llm/stream'], { provider: 'p' })
    await a.whenStarted
    await tick()
    first.dispose()
    const second = start({ p: { maxConcurrent: 1, queueTimeoutMs: 600000 } })
    const c = call(second.listeners['llm/stream'], { provider: 'p' })
    await tick()
    expect([a.started, b.started, c.started]).toEqual([true, false, false])   // still one at a time, and nobody failed
    a.finish(); await a.done; await b.whenStarted
    expect(c.started).toBe(false)
    b.finish(); await b.done; await c.whenStarted
    c.finish()
    expect((await c.done).at(-1)).toEqual({ type: 'finish', reason: { kind: 'stop' } })
    expect(b.chunks.at(-1)).toEqual({ type: 'finish', reason: { kind: 'stop' } })
  })

  it('lets the queue of a provider through when the new settings no longer gate it', async () => {
    const root = {}
    const start = (providers) => { const f = fakeCtx(); f.ctx.root = root; apply(f.ctx, { providers }); return f }
    const first = start({ p: { maxConcurrent: 1 } })
    const a = call(first.listeners['llm/stream'], { provider: 'p' })
    const b = call(first.listeners['llm/stream'], { provider: 'p' })
    await a.whenStarted
    await tick()
    first.dispose()
    start({ other: { maxConcurrent: 1 } })
    await b.whenStarted
    a.finish(); b.finish()
    await Promise.all([a.done, b.done])
  })

  it('notes when a request left the queue, for plugins that time requests from outside the gate', async () => {
    const { listener } = setup()
    const a = call(listener, { provider: 'p' })
    const options = { provider: 'p' }
    const b = call(listener, options)
    await a.whenStarted
    const times = () => globalThis[Symbol.for('dsh-llm-gate.dispatched')]
    expect(times()?.get(options)).toBeUndefined()
    await new Promise((r) => setTimeout(r, 20))
    const freed = Date.now()
    a.finish(); await a.done; await b.whenStarted
    expect(times().get(options)).toBeGreaterThanOrEqual(freed)
    b.finish(); await b.done
  })

  it('switches finishFirst on only once nothing of that provider runs or waits, so the queue is never let go at once', async () => {
    const root = {}
    const start = (providers) => { const f = fakeCtx(); f.ctx.root = root; apply(f.ctx, { providers }); return f }
    const first = start({ p: { maxConcurrent: 1 } })
    const a = call(first.listeners['llm/stream'], { provider: 'p', sessionId: 'A' })
    const b = call(first.listeners['llm/stream'], { provider: 'p', sessionId: 'B' })
    await a.whenStarted
    await tick()
    const second = start({ p: { maxConcurrent: 1, finishFirst: true, maxHoldMs: 0 } })
    const c = call(second.listeners['llm/stream'], { provider: 'p', sessionId: 'C' })
    await tick()
    expect([b.started, c.started]).toEqual([false, false])
    a.finish(); await a.done; await b.whenStarted
    expect(c.started).toBe(false)
    b.finish(); await b.done; await c.whenStarted
    c.finish(); await c.done
    // idle now: the next request gets the new kind of gate, and still only one runs at a time
    const d = call(second.listeners['llm/stream'], { provider: 'p', sessionId: 'D' })
    const e = call(second.listeners['llm/stream'], { provider: 'p', sessionId: 'E' })
    await d.whenStarted
    await tick()
    expect(e.started).toBe(false)
    d.finish(); await d.done; await e.whenStarted
    e.finish(); await e.done
  })

  it('really has finishFirst on after such a switch: a chat that is still working keeps its slot', async () => {
    const root = {}
    const start = (providers) => { const f = fakeCtx(); f.ctx.root = root; apply(f.ctx, { providers }); return f }
    start({ p: { maxConcurrent: 1 } })
    const f = start({ p: { maxConcurrent: 1, finishFirst: true, maxHoldMs: 60000 } })
    f.listeners['agent/status']({ agent: { id: 'D', status: 'running' } })
    const d = call(f.listeners['llm/stream'], { provider: 'p', sessionId: 'D' })
    await d.whenStarted
    d.finish(); await d.done            // D runs a tool now
    const e = call(f.listeners['llm/stream'], { provider: 'p', sessionId: 'E' })
    await tick(); await tick()
    expect(e.started).toBe(false)       // a plain gate would let E in here
    f.listeners['agent/status']({ agent: { id: 'D', status: 'idle' } })
    await new Promise((r) => setTimeout(r, 1100))
    expect(e.started).toBe(true)
    e.finish(); await e.done
  })

  it('forgets which chats were working once finishFirst is off, so nothing stale comes back with it', async () => {
    const root = {}
    const start = (providers) => { const f = fakeCtx(); f.ctx.root = root; apply(f.ctx, { providers }); return f }
    const on = start({ p: { maxConcurrent: 1, finishFirst: true, maxHoldMs: 60000 } })
    on.listeners['agent/status']({ agent: { id: 'S', status: 'running' } })   // a subagent whose end nobody will report
    start({ p: { maxConcurrent: 1 } })
    const again = start({ p: { maxConcurrent: 1, finishFirst: true, maxHoldMs: 60000 } })
    const s = call(again.listeners['llm/stream'], { provider: 'p', sessionId: 'S' })
    await s.whenStarted
    s.finish(); await s.done
    const o = call(again.listeners['llm/stream'], { provider: 'p', sessionId: 'O' })
    await tick(); await tick()
    expect(o.started).toBe(true)        // S is not known as working, so its slot is not held for it
    o.finish(); await o.done
  })

  it('leaves a provider alone that another copy of the plugin gates and this one does not list', async () => {
    const root = {}
    const start = (providers) => { const f = fakeCtx(); f.ctx.root = root; apply(f.ctx, { providers }); return f }
    const empty = start({})
    for (const options of [{ maxConcurrent: 1 }, { maxConcurrent: 1, finishFirst: true }]) {
      start({ p: options })
      const a = call(empty.listeners['llm/stream'], { provider: 'p', sessionId: 'A' })
      await a.whenStarted
      a.finish()
      expect((await a.done).at(-1)).toEqual({ type: 'finish', reason: { kind: 'stop' } })
    }
  })

  it('does not make a request wait for itself when the plugin is loaded twice in one dsh', async () => {
    const root = {}
    const start = () => { const f = fakeCtx(); f.ctx.root = root; apply(f.ctx, { providers: { p: { maxConcurrent: 1 } } }); return f }
    const outer = start().listeners['llm/stream']
    const inner = start().listeners['llm/stream']
    const options = { provider: 'p' }
    let started = false
    const done = (async () => { for await (const chunk of outer(options, () => inner(options, async function* () { started = true; yield { type: 'finish', reason: { kind: 'stop' } } }))) void chunk })()
    await tick(); await tick()
    expect(started).toBe(true)
    await done
    const again = call(outer, { provider: 'p' })   // and the slot came back
    await again.whenStarted
    again.finish(); await again.done
  })

  it('does not lose a slot when the log line cannot be written', async () => {
    // cordis calls every log exporter in a row, so a faulty one in another plugin makes logger.info throw
    const { ctx, listener } = setup()
    ctx.logger.info.mockImplementation(() => { throw new Error('exporter boom') })
    const a = call(listener, { provider: 'p' })
    const b = call(listener, { provider: 'p' })
    await a.whenStarted
    await tick()
    a.finish(); await a.done; await b.whenStarted
    b.finish(); await b.done
    const c = call(listener, { provider: 'p' })
    await c.whenStarted
    c.finish(); await c.done
  })

  it('releases the slot when the consumer throws into the stream', async () => {
    const { listener } = setup()
    const a = call(listener, { provider: 'p' }, { consume: false })
    await a.iterator.next()
    const b = call(listener, { provider: 'p' })
    await tick()
    expect(b.started).toBe(false)
    await expect(a.iterator.throw(new Error('consumer bailed'))).rejects.toThrow('consumer bailed')
    await b.whenStarted
    b.finish()
    await b.done
  })

  it('forwards return() to the downstream stream so the adapter can clean up', async () => {
    const { listener } = setup()
    let cleaned = false
    async function* next() {
      try { yield { type: 'start' }; await new Promise(() => {}) } finally { cleaned = true }
    }
    const iterator = listener({ provider: 'p' }, next)[Symbol.asyncIterator]()
    await iterator.next()
    await iterator.return()
    expect(cleaned).toBe(true)
  })

  it('logs queued and dispatched only for requests that waited', async () => {
    const { ctx, listener } = setup()
    const a = call(listener, { provider: 'p' })
    const b = call(listener, { provider: 'p', purpose: 'compaction', sessionId: 'session-abcdef1234' })
    await a.whenStarted
    await tick()
    a.finish()
    await a.done
    await b.whenStarted
    b.finish()
    await b.done
    const lines = ctx.logger.info.mock.calls.map(([line]) => line)
    expect(lines).toEqual([
      expect.stringMatching(/^llm-gate: p purpose=compaction session=abcdef12 queued \(depth 1\)$/),
      expect.stringMatching(/^llm-gate: p purpose=compaction session=abcdef12 dispatched after \d+ms$/),
    ])
  })

  it('prints only its own log lines, on stderr and never on stdout', () => {
    const { ctx, dispose } = setup()
    const [exporter] = ctx.logger.exporter.mock.calls[0]
    const err = vi.spyOn(process.stderr, 'write').mockImplementation((_line, done) => { done?.(); return true })
    const out = vi.spyOn(process.stdout, 'write').mockImplementation(() => true)
    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    try {
      exporter.export({ args: ['llm-gate: p queued (depth 1)'] })
      exporter.export({ args: ['other-plugin: hello'] })
      exporter.export({ args: [new Error('not a string')] })
      expect(err.mock.calls.map(([line]) => line)).toEqual(['llm-gate: p queued (depth 1)\n'])
      expect(out).not.toHaveBeenCalled()
      expect(log).not.toHaveBeenCalled()
    } finally { err.mockRestore(); out.mockRestore(); log.mockRestore(); dispose() }
  })

  it('survives a closed stderr pipe, and listens for its error only while a line of its own is on its way', async () => {
    await new Promise((resolve) => setImmediate(resolve))   // lines of earlier tests have settled
    const before = process.stderr.listenerCount('error')
    const { ctx, dispose } = setup()
    const [exporter] = ctx.logger.exporter.mock.calls[0]
    const callbacks = []
    const finish = (error) => callbacks.shift()(error)
    const err = vi.spyOn(process.stderr, 'write').mockImplementation((_line, done) => { callbacks.push(done); return true })
    try {
      exporter.export({ args: ['llm-gate: p queued (depth 1)'] })
      exporter.export({ args: ['llm-gate: p queued (depth 1)'] })
      expect(process.stderr.listenerCount('error')).toBe(before + 1)
      finish(new Error('write EPIPE'))
      // Node emits the error one tick after it has called back, so the listener has to outlive the callback.
      await new Promise((resolve) => process.nextTick(resolve))
      expect(process.stderr.listenerCount('error')).toBe(before + 1)
      expect(() => process.stderr.emit('error', new Error('write EPIPE'))).not.toThrow()
      // The second line is still on its way, so the listener stays after the first one is done.
      await new Promise((resolve) => setImmediate(resolve))
      expect(process.stderr.listenerCount('error')).toBe(before + 1)
      const last = callbacks.shift()
      last(new Error('write EPIPE')); last(new Error('write EPIPE'))   // a wrapper around stderr may call back twice
      await new Promise((resolve) => setImmediate(resolve))
      // dsh's own stderr writes fail as they do without the plugin.
      expect(process.stderr.listenerCount('error')).toBe(before)
      exporter.export({ args: ['llm-gate: p queued (depth 1)'] })   // and the next line of the plugin is covered again
      expect(process.stderr.listenerCount('error')).toBe(before + 1)
      callbacks.shift()(null)
      await new Promise((resolve) => setImmediate(resolve))
      expect(process.stderr.listenerCount('error')).toBe(before)
      err.mockImplementation(() => { throw new Error('closed') })
      expect(() => exporter.export({ args: ['llm-gate: p queued (depth 1)'] })).not.toThrow()
      expect(process.stderr.listenerCount('error')).toBe(before)
    } finally { err.mockRestore(); dispose() }
  })
  it('still listens one tick after the write of a single line has called back, which is when Node reports the error', async () => {
    await new Promise((resolve) => setImmediate(resolve))
    const before = process.stderr.listenerCount('error')
    const { ctx, dispose } = setup()
    const [exporter] = ctx.logger.exporter.mock.calls[0]
    let done
    const err = vi.spyOn(process.stderr, 'write').mockImplementation((_line, callback) => { done = callback; return true })
    try {
      exporter.export({ args: ['llm-gate: p queued (depth 1)'] })
      done(new Error('write EPIPE'))
      await new Promise((resolve) => process.nextTick(resolve))
      expect(process.stderr.listenerCount('error')).toBe(before + 1)
      await new Promise((resolve) => setImmediate(resolve))
      expect(process.stderr.listenerCount('error')).toBe(before)
    } finally { err.mockRestore(); dispose() }
  })
})

describe('Config', () => {
  it('accepts a minimal provider entry and defaults providers to {}', () => {
    expect(Config({ providers: { llamacpp: { maxConcurrent: 1 } } })).toEqual({ providers: { llamacpp: { maxConcurrent: 1 } } })
    expect(Config({})).toEqual({ providers: {} })
  })

  it('rejects maxConcurrent below 1 and missing maxConcurrent', () => {
    expect(() => Config({ providers: { x: { maxConcurrent: 0 } } })).toThrow(/maxConcurrent/)
    expect(() => Config({ providers: { x: {} } })).toThrow(/maxConcurrent/)
  })
})
