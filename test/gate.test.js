import { describe, expect, it, vi } from 'vitest'
import { Config, Gate, GateError, apply } from '../src/index.js'

const tick = () => new Promise((resolve) => setTimeout(resolve, 0))

function fakeCtx() {
  const listeners = {}
  const disposers = []
  const ctx = {
    on: (event, callback) => { listeners[event] = callback },
    effect: (setup) => { disposers.push(setup()) },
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

  it('dispose rejects every waiter', async () => {
    const gate = new Gate({ maxConcurrent: 1 })
    await gate.acquire()
    const b = gate.acquire()
    const c = gate.acquire()
    gate.dispose(new GateError('gone', 'GATE_DISPOSED'))
    await expect(b).rejects.toMatchObject({ code: 'GATE_DISPOSED' })
    await expect(c).rejects.toMatchObject({ code: 'GATE_DISPOSED' })
    expect(gate.depth).toBe(0)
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

  it('rejects queued requests on plugin dispose', async () => {
    const { listener, dispose } = setup()
    const a = call(listener, { provider: 'p' })
    const b = call(listener, { provider: 'p' })
    await a.whenStarted
    await tick()
    dispose()
    expect((await b.done)[0].reason.failure.code).toBe('GATE_DISPOSED')
    a.finish()
    await a.done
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
      expect.stringMatching(/^llm-gate: p purpose=compaction session=session- queued \(depth 1\)$/),
      expect.stringMatching(/^llm-gate: p purpose=compaction session=session- dispatched after \d+ms$/),
    ])
  })

  it('prints only its own log lines through the exporter', () => {
    const { ctx } = setup()
    const [exporter] = ctx.logger.exporter.mock.calls[0]
    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    try {
      exporter.export({ args: ['llm-gate: p queued (depth 1)'] })
      exporter.export({ args: ['other-plugin: hello'] })
      exporter.export({ args: [new Error('not a string')] })
      expect(log.mock.calls).toEqual([['llm-gate: p queued (depth 1)']])
    } finally {
      log.mockRestore()
    }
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
