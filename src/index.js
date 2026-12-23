import z from '@deepseek-ai/schemastery'

export const name = 'llm-gate'
export const inject = ['llm']

const providerSchema = z.object({
  maxConcurrent: z.number().step(1).min(1).required(),
  maxQueued: z.number().step(1).min(0),
  queueTimeoutMs: z.number().min(1),
  finishFirst: z.boolean(),
  maxHoldMs: z.number().min(0),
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
    if (this.waiting.length >= this.maxQueued) return Promise.reject(this.queueFull())
    return this.wait(signal)
  }

  queueFull() {
    return new GateError(`queue full (${this.maxQueued} waiting)`, 'QUEUE_FULL')
  }

  wait(signal, key) {
    return new Promise((resolve, reject) => {
      const waiter = { resolve, reject, signal, key, cleanup: () => {} }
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

const DEFAULT_HOLD_MS = 30000
const WAKE_MS = 1000   // a chat that looks done can go on a moment later: its subagent finished, or a message was waiting
const MAX_TIMER_MS = 2 ** 31 - 1

/**
 * A gate whose slots belong to conversations. A slot stays with one until it is done, also while it runs a
 * tool, so the server does not have to read another conversation in between. Subagents go before their parent.
 * `running` holds the ids of working conversations and `parentOf` gives a subagent's parent; call `drain` when
 * either changes.
 */
export class FinishFirstGate extends Gate {
  constructor({ maxHoldMs = DEFAULT_HOLD_MS, ...options }, { running, parentOf }) {
    super(options)
    this.maxHoldMs = maxHoldMs
    this.running = running
    this.parentOf = parentOf
    // line: the conversation and its parents, kept because dsh 0.1 closes a subagent as soon as it is done.
    // busy: a request is in flight. last: when the last one ended. worked, done: whether its family was seen
    // working since then, and when it stopped.
    this.slots = new Set()
  }

  acquire(signal, key = Symbol('no conversation')) {
    if (signal?.aborted) return Promise.reject(signal.reason)
    const granted = this.wait(signal, key)
    const waiter = this.waiting.at(-1)
    this.drain()
    if (this.waiting.includes(waiter) && this.waiting.length > this.maxQueued) {
      this.waiting.splice(this.waiting.indexOf(waiter), 1)
      waiter.cleanup()
      waiter.reject(this.queueFull())
    }
    return granted
  }

  /** The conversation itself, then its parent, and so on. */
  lineOf(key) {
    const line = []
    for (let id = key; id !== undefined; id = this.parentOf(id)) line.push(id)
    return line
  }

  /** The first waiting request of a subagent below `key`, else of `key` itself. */
  waitingUnder(key) {
    return this.waiting.find((w) => w.key !== key && this.lineOf(w.key).includes(key)) ?? this.waiting.find((w) => w.key === key)
  }

  /** The request that should get this conversation's slot next, or undefined when it is still working or none of its family waits. */
  nextFor({ line }) {
    for (const id of line) {
      const waiter = this.waitingUnder(id)
      if (waiter !== undefined || this.running.has(id)) return waiter
    }
    return undefined
  }

  /** Until when an unused slot is kept for the conversation it belongs to. */
  keptUntil(slot) {
    const { line, last } = slot
    if ([...this.running].some((id) => this.lineOf(id).at(-1) === line.at(-1))) {
      slot.worked = true
      slot.done = undefined
      // One slot is enough: whoever goes on next may already have another one.
      const next = line.find((id) => this.running.has(id)) ?? line.at(-1)
      if ([...this.slots].some((other) => other !== slot && other.line.includes(next))) return last
      return last + this.maxHoldMs
    }
    if (!slot.worked) return last
    slot.done ??= Date.now()
    return slot.done + Math.min(WAKE_MS, this.maxHoldMs)
  }

  give(slot, waiter) {
    this.waiting.splice(this.waiting.indexOf(waiter), 1)
    waiter.cleanup()
    Object.assign(slot, { line: this.lineOf(waiter.key), busy: true, worked: false, done: undefined })
    let released = false
    waiter.resolve(() => {
      if (released) return
      released = true
      slot.busy = false
      slot.last = Date.now()
      this.drain()
    })
  }

  drain() {
    clearTimeout(this.timer)
    for (const slot of this.slots) {
      if (slot.busy) continue
      const over = this.keptUntil(slot) <= Date.now()
      const waiter = this.nextFor(slot) ?? (over ? this.waitingUnder(slot.line.at(-1)) : undefined)
      if (waiter !== undefined) this.give(slot, waiter)
      else if (over) this.slots.delete(slot)
    }
    while (this.slots.size < this.limit && this.waiting.length > 0) {
      const slot = {}
      this.give(slot, this.waitingUnder(this.waiting[0].key))
      this.slots.add(slot)
    }
    const kept = [...this.slots].filter((slot) => !slot.busy)
    if (this.waiting.length > 0 && kept.length > 0) {
      const next = Math.min(...kept.map((slot) => this.keptUntil(slot))) - Date.now()
      this.timer = setTimeout(() => this.drain(), Math.min(next, MAX_TIMER_MS))
    }
  }

  dispose(reason) {
    clearTimeout(this.timer)
    super.dispose(reason)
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
  const running = new Set()   // ids of the conversations that are working right now
  const parentOf = (id) => {
    const header = ctx.get('sessions')?.get(id)?.header
    return header?.origin === 'subagent' && header.parentSession !== undefined ? String(header.parentSession) : undefined
  }
  const gates = new Map(Object.entries(config.providers ?? {}).map(([provider, options]) => [
    provider, options.finishFirst ? new FinishFirstGate(options, { running, parentOf }) : new Gate(options),
  ]))
  const finishing = [...gates.values()].filter((gate) => gate instanceof FinishFirstGate)
  if (finishing.length > 0) {
    const update = (id, works) => {
      if (works) running.add(String(id))
      else running.delete(String(id))
      for (const gate of finishing) gate.drain()
    }
    ctx.on('agent/status', ({ agent }) => update(agent.id, agent.status === 'running'))
    ctx.on('session/disposed', (session) => update(session.id, false))
  }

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

    const tag = tagOf(options)
    const queuedAt = Date.now()
    const depth = gate.depth
    const slot = gate.acquire(options.signal, options.sessionId === undefined ? undefined : String(options.sessionId))
    const waits = gate.depth > depth
    if (waits) ctx.logger.info(`llm-gate: ${tag} queued (depth ${gate.depth})`)

    let release
    try {
      release = await slot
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
