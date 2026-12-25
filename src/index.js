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

const MAX_TIMER_MS = 2 ** 31 - 1   // a longer setTimeout fires after 1 ms

/** One provider's semaphore: `maxConcurrent` holders, the rest wait FIFO. */
export class Gate {
  constructor(options) {
    this.active = 0
    this.waiting = []
    this.configure(options)
  }

  /** New limits, also while requests are waiting or in flight. */
  configure({ maxConcurrent, maxQueued = Infinity, queueTimeoutMs }) {
    this.limit = maxConcurrent
    this.maxQueued = maxQueued
    this.queueTimeoutMs = queueTimeoutMs
    for (const waiter of this.waiting) waiter.arm()
    this.drain()
  }

  /** Nothing in flight and nobody waiting. */
  get idle() {
    return this.active === 0 && this.waiting.length === 0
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
      const waiter = { resolve, reject, signal, key, since: Date.now(), timer: undefined }
      const leave = () => {
        const index = this.waiting.indexOf(waiter)
        if (index !== -1) this.waiting.splice(index, 1)
        waiter.cleanup()
        if (this.waiting.length === 0) clearTimeout(this.timer)   // nobody is left to give a kept slot to
      }
      const onAbort = () => { leave(); reject(signal.reason) }
      /** Start the queue timeout, counted from when the request began to wait. Again when the setting changes. */
      waiter.arm = () => {
        clearTimeout(waiter.timer)
        const timeout = this.queueTimeoutMs
        if (timeout === undefined) return
        waiter.timer = setTimeout(() => {
          leave()
          reject(new GateError(`queue timeout after ${timeout}ms`, 'QUEUE_TIMEOUT'))
        }, Math.min(Math.max(0, timeout - (Date.now() - waiter.since)), MAX_TIMER_MS))
        waiter.timer.unref?.()   // a waiting request does not keep dsh from exiting
      }
      waiter.cleanup = () => {
        clearTimeout(waiter.timer)
        signal?.removeEventListener('abort', onAbort)
      }
      signal?.addEventListener('abort', onAbort, { once: true })
      waiter.arm()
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

  /** Let everybody who waits through, without counting them: this provider is no longer gated. */
  open() {
    for (const waiter of this.waiting.splice(0)) {
      waiter.cleanup()
      waiter.resolve(() => {})
    }
  }
}

const DEFAULT_HOLD_MS = 30000
const WAKE_MS = 1000   // a chat that looks done can go on a moment later: its subagent finished, or a message was waiting

/**
 * A gate whose slots belong to conversations. A slot stays with one until it is done, also while it runs a
 * tool, so the server does not have to read another conversation in between. Subagents go before their parent.
 * `running` holds the ids of working conversations and `parentOf` gives a subagent's parent; call `drain` when
 * either changes.
 */
export class FinishFirstGate extends Gate {
  constructor(options, sources) {
    super(options)
    this.configure(options, sources)
  }

  /** Without sources it keeps the ones it has. The base constructor calls this once before they are known. */
  configure({ maxHoldMs = DEFAULT_HOLD_MS, ...options }, { running = this.running ?? new Set(), parentOf = this.parentOf ?? (() => undefined) } = {}) {
    // line: the conversation and its parents, kept because dsh 0.1 closes a subagent as soon as it is done.
    // busy: a request is in flight. last: when the last one ended. worked, done: whether its family was seen
    // working since then, and when it stopped.
    this.slots ??= new Set()
    Object.assign(this, { maxHoldMs, running, parentOf })
    super.configure(options)
  }

  get idle() {
    return this.waiting.length === 0 && [...this.slots].every((slot) => !slot.busy)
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
      // One slot is enough: whoever goes on next may already have another one. Of two unused ones the one that was
      // used last stays, because it is the one that will be held longest.
      const next = line.find((id) => this.running.has(id)) ?? line.at(-1)
      const order = [...this.slots]
      const outlasts = (other) => other.busy || other.last > last || (other.last === last && order.indexOf(other) < order.indexOf(slot))
      if (order.some((other) => other !== slot && other.line.includes(next) && outlasts(other))) return last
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
    if (this.slots.size > this.limit) {
      // maxConcurrent was lowered: unused slots go until it fits, also if their conversation is not done.
      // First the ones whose time is over anyway, then the one that was used longest ago.
      const now = Date.now()
      const unused = [...this.slots].filter((slot) => !slot.busy).map((slot) => ({ slot, over: this.keptUntil(slot) <= now }))
      unused.sort((a, b) => b.over - a.over || a.slot.last - b.slot.last)
      for (const { slot } of unused) if (this.slots.size > this.limit) this.slots.delete(slot)
    }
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

  open() {
    clearTimeout(this.timer)
    super.open()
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

// stdout carries dsh's answer in headless mode and its protocol with --json, ACP and the SDK, so lines go to stderr.
// A write to a closed stderr pipe (a tee that died) comes back as an 'error' event, which ends dsh when nobody listens.
// Listen only while a line of ours is on its way, so dsh's own writes behave as they do without this plugin.
const swallow = () => {}
let writing = 0
const written = () => { if (--writing === 0) process.stderr.off('error', swallow) }
function print(line) {
  if (writing++ === 0) process.stderr.on('error', swallow)
  // Node reports a failed write to the callback first and emits the error on the next tick, before any setImmediate.
  let once = () => { once = () => {}; setImmediate(written) }
  try { process.stderr.write(`${line}\n`, () => once()) } catch { once = () => {}; written() }
}

// When each request left the queue, for plugins that time requests and may sit outside the gate in the waterfall
// (dsh-context-budget, dsh-turn-doctor): the wait for a slot is not the server being slow.
const DISPATCHED = Symbol.for('dsh-llm-gate.dispatched')

// dsh restarts the plugin when its settings change. The gates stay with the host, so requests that wait or are
// in flight keep their place and still count towards the limit.
const hosts = new WeakMap()   // the cordis root -> { gates, running, holding }

export function apply(ctx, config = {}) {
  const root = ctx[Symbol.for('cordis.root')] ?? ctx.root ?? ctx
  if (!hosts.has(root)) hosts.set(root, { gates: new Map(), running: new Set(), holding: new WeakSet() })
  // running: ids of the conversations that are working right now. holding: requests that have a slot.
  const { gates, running, holding } = hosts.get(root)
  const parentOf = (id) => {
    const header = ctx.get('sessions')?.get(id)?.header
    return header?.origin === 'subagent' && header.parentSession !== undefined ? String(header.parentSession) : undefined
  }
  const wanted = config.providers ?? {}
  const isFinishFirst = (gate) => gate instanceof FinishFirstGate
  const create = (options) => (options.finishFirst ? new FinishFirstGate(options, { running, parentOf }) : new Gate(options))
  for (const [provider, gate] of gates) {
    const options = wanted[provider]
    // A provider that is no longer listed is no longer gated: what waits for it goes out at once.
    if (options === undefined) { gates.delete(provider); gate.open() } else gate.configure(options, { running, parentOf })
  }
  for (const [provider, options] of Object.entries(wanted)) if (!gates.has(provider)) gates.set(provider, create(options))
  /** The gate of a provider. finishFirst is switched on or off once nothing of that provider runs or waits. */
  const gateOf = (provider) => {
    const gate = gates.get(provider)
    const options = wanted[provider]   // undefined for a gate that another copy of this plugin set up
    if (gate === undefined || options === undefined || isFinishFirst(gate) === Boolean(options.finishFirst) || !gate.idle) return gate
    clearTimeout(gate.timer)
    const fresh = create(options)
    gates.set(provider, fresh)
    return fresh
  }
  for (const provider of [...gates.keys()]) gateOf(provider)
  if (Object.values(wanted).some((options) => options.finishFirst) || [...gates.values()].some(isFinishFirst)) {
    const update = (id, works) => {
      if (works) running.add(String(id))
      else running.delete(String(id))
      for (const gate of gates.values()) if (isFinishFirst(gate)) gate.drain()
    }
    ctx.on('agent/status', ({ agent }) => update(agent.id, agent.status === 'running'))
    ctx.on('session/disposed', (session) => update(session.id, false))
  } else running.clear()   // nobody keeps it up to date now

  // A log exporter of another plugin that throws must not cost a slot.
  const log = (line) => { try { ctx.logger.info(line) } catch { /* the line is lost, the request goes on */ } }

  // The dsh host keeps plugin logs in memory only; print just this plugin's lines.
  ctx.logger.exporter({
    export: (message) => {
      const line = message.args[0]
      if (typeof line === 'string' && line.startsWith('llm-gate:')) print(line)
    },
  })

  ctx.on('llm/stream', async function* (options, next) {
    const gate = gateOf(options.provider)
    // A request that already has its slot, from a second copy of this plugin in the same dsh, must not wait for another.
    if (gate === undefined || holding.has(options)) return yield* next()

    const tag = tagOf(options)
    const queuedAt = Date.now()
    const depth = gate.depth
    const slot = gate.acquire(options.signal, options.sessionId === undefined ? undefined : String(options.sessionId))
    const waits = gate.depth > depth
    if (waits) log(`llm-gate: ${tag} queued (depth ${gate.depth})`)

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
    if (waits) log(`llm-gate: ${tag} dispatched after ${Date.now() - queuedAt}ms`)
    try { (globalThis[DISPATCHED] ??= new WeakMap()).set(options, Date.now()) } catch { /* options is always an object in dsh */ }

    try { holding.add(options) } catch { /* options is always an object in dsh */ }
    try {
      yield* next()
    } finally {
      holding.delete(options)
      release()
    }
  })
}
