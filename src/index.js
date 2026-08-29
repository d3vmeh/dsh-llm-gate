import z from '@deepseek-ai/schemastery'

export const name = 'llm-gate'
export const inject = ['llm']

const providerSchema = z.object({
  maxConcurrent: z.number().step(1).min(1).required(),
  maxQueued: z.number().step(1).min(0),
  queueTimeoutMs: z.number().min(1),
})

export const Config = z.object({
  providers: z.dict(providerSchema).default({}),
})

export class GateError extends Error {
  constructor(message, code) {
    super(message)
    this.name = 'GateError'
    this.code = code
  }
}

/** One provider's semaphore: `maxConcurrent` holders, the rest wait FIFO. */
export class Gate {
  constructor({ maxConcurrent, maxQueued = Infinity, queueTimeoutMs }) {
    this.limit = maxConcurrent
    this.maxQueued = maxQueued
    this.queueTimeoutMs = queueTimeoutMs
    this.active = 0
    this.waiting = []
  }

  get depth() {
    return this.waiting.length
  }

  acquire(signal) {
    if (signal?.aborted) return Promise.reject(signal.reason)
    if (this.active < this.limit) {
      this.active += 1
      return Promise.resolve(this.releaser())
    }
    if (this.waiting.length >= this.maxQueued) {
      return Promise.reject(new GateError(`queue full (${this.maxQueued} waiting)`, 'QUEUE_FULL'))
    }
    return new Promise((resolve, reject) => {
      const waiter = { resolve, reject, signal, cleanup: () => {} }
      const leave = () => {
        const index = this.waiting.indexOf(waiter)
        if (index !== -1) this.waiting.splice(index, 1)
        waiter.cleanup()
      }
      const onAbort = () => { leave(); reject(signal.reason) }
      const timer = this.queueTimeoutMs === undefined ? undefined : setTimeout(() => {
        leave()
        reject(new GateError(`queue timeout after ${this.queueTimeoutMs}ms`, 'QUEUE_TIMEOUT'))
      }, this.queueTimeoutMs)
      waiter.cleanup = () => {
        clearTimeout(timer)
        signal?.removeEventListener('abort', onAbort)
      }
      signal?.addEventListener('abort', onAbort, { once: true })
      this.waiting.push(waiter)
    })
  }

  releaser() {
    let released = false
    return () => {
      if (released) return
      released = true
      this.active -= 1
      this.drain()
    }
  }

  drain() {
    while (this.active < this.limit && this.waiting.length > 0) {
      const waiter = this.waiting.shift()
      waiter.cleanup()
      if (waiter.signal?.aborted) {
        waiter.reject(waiter.signal.reason)
        continue
      }
      this.active += 1
      waiter.resolve(this.releaser())
    }
  }

  dispose(reason) {
    for (const waiter of this.waiting.splice(0)) {
      waiter.cleanup()
      waiter.reject(reason)
    }
  }
}

function finishChunk(error) {
  const message = error instanceof Error ? error.message : String(error)
  if (error instanceof GateError) {
    return { type: 'finish', reason: { kind: 'error', failure: { message, code: error.code } } }
  }
  return { type: 'finish', reason: { kind: 'aborted', failure: { message, code: 'ABORTED' } } }
}

function tagOf(options) {
  let tag = options.provider
  if (options.purpose !== undefined) tag += ` purpose=${options.purpose}`
  if (options.sessionId !== undefined) tag += ` session=${String(options.sessionId).replace(/^session-/, '').slice(0, 8)}`
  return tag
}

export function apply(ctx, config = {}) {
  const gates = new Map(
    Object.entries(config.providers ?? {}).map(([provider, options]) => [provider, new Gate(options)]),
  )

  ctx.effect(() => () => {
    for (const gate of gates.values()) gate.dispose(new GateError('llm-gate disposed', 'GATE_DISPOSED'))
  }, 'llm-gate: reject queued waits')

  // The dsh host keeps plugin logs in memory only; print just this plugin's lines.
  ctx.logger.exporter({
    export: (message) => {
      const line = message.args[0]
      if (typeof line === 'string' && line.startsWith('llm-gate:')) console.log(line)
    },
  })

  ctx.on('llm/stream', async function* (options, next) {
    const gate = gates.get(options.provider)
    if (gate === undefined) return yield* next()

    const waits = gate.active >= gate.limit && gate.depth < gate.maxQueued
    const tag = tagOf(options)
    const queuedAt = Date.now()
    if (waits) ctx.logger.info(`llm-gate: ${tag} queued (depth ${gate.depth + 1})`)

    let release
    try {
      release = await gate.acquire(options.signal)
    } catch (error) {
      yield finishChunk(error)
      return
    }
    if (options.signal?.aborted) {
      release()
      yield finishChunk(options.signal.reason)
      return
    }
    if (waits) ctx.logger.info(`llm-gate: ${tag} dispatched after ${Date.now() - queuedAt}ms`)

    try {
      yield* next()
    } finally {
      release()
    }
  })
}
