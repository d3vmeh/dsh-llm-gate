# dsh-llm-gate

Per-provider concurrency gate for [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness) model requests.

If a provider can only serve a fixed number of requests at once (e.g a local `llama-server` with `--parallel 1`), every extra request is deferred by the server with nothing sent back. The client cannot tell "waiting for a slot" from "dead", and Node HTTP layer times out after 300 seconds with `terminated`. In practice this happens when there is overlap between a subagent and the main agent or compaction and the agent.

This plugin holds surplus requests inside dsh instead. A request waits in a FIFO queue before any HTTP request is made so no timeout is running while it waits. When a slot frees, the next request is dispatched.

## Install

```
dsh plugin --profile web add dsh-llm-gate
```

In the desktop app, install `dsh-llm-gate` from the Plugins page instead.

Then configure the providers to gate in `~/.dsh/profiles/web/cordis.patch.yml` (`profiles/desktop` for the desktop app). A new file ends with a line that is only `[]`. Replace that line, because dsh won't start if there is anything after it.

```yaml
- id: llm-gate
  config:
    providers:
      llamacpp:
        maxConcurrent: 1
        maxQueued: 16
        queueTimeoutMs: 3600000
```

The provider key is the route name from your `llm-pi-ai.providers` (or other adapter) settings. Providers not listed are not gated. Restart dsh and open a new session.

Check the composed config with `dsh --profile web --dump-config` (this doesn't work for the desktop profile).

## Settings

| Setting | Required | Meaning |
|---|---|---|
| `maxConcurrent` | yes | Requests allowed in flight to this provider. For llama.cpp, match `--parallel`. |
| `maxQueued` | no | Requests allowed to wait. Beyond this, a request fails at once with `QUEUE_FULL`. Default: unlimited. |
| `queueTimeoutMs` | no | Longest a request may wait for a slot before failing with `QUEUE_TIMEOUT`. Default: wait indefinitely. |
| `finishFirst` | no | Let one conversation finish before the next one starts (see below). Default: `false`. |
| `maxHoldMs` | no | Only with `finishFirst`: how long a slot is kept for a conversation that isn't sending requests. Default: `30000` (30 seconds). |

Queue failures end the turn with the code shown. They are not retried by `dsh-llm-retry`.

## Let one conversation finish first

By default the queue is first come, first served. If two chats are busy, or a chat has subagents, they take turns after every step. That's fine while your server can keep all of them in its prompt cache. When it can't, every turn means reading a whole conversation again.

If your server doesn't have the memory for a bigger cache, turn on `finishFirst`. I tried it with two subagents reading files on Qwen4-35B, with a llama.cpp cache that was too small for them. The task took 133 seconds instead of 253, and the server read 33,000 tokens instead of 119,000.

```yaml
- id: llm-gate
  config:
    providers:
      llamacpp:
        maxConcurrent: 1
        finishFirst: true
```

A conversation then keeps its slot until it's done, even while it runs a tool. If it starts subagents, they go first, and then the main chat continues with their results. With one slot they run one after the other. Other chats wait until all of that is done.

This means a quick question in another chat can wait a long time, for example while a chat works towards a goal. If a conversation sends no request for 30 seconds, for example during a slow tool or while it waits for your approval, the next chat gets the slot. You can change that time with `maxHoldMs`. If you also use `queueTimeoutMs` or `maxQueued`, set them high enough, because more requests wait and they wait longer.

With `maxConcurrent: 2`, two chats can each keep a slot. A chat with several subagents can use both.

## What you will see

The plugin prints a line to the dsh terminal (on stderr) only when a request has to wait:

```
llm-gate: llamacpp session=a61e6e40 queued (depth 1)
llm-gate: llamacpp session=a61e6e40 dispatched after 5730ms
```

`purpose=compaction` or `purpose=session-title` is added for auxiliary requests. Requests that get a slot immediately print nothing.

The desktop app has no terminal. There you can see these lines with `/logs` if you also install [dsh-logbook](https://github.com/d3vmeh/dsh-logbook).

## Notes

- This gate serializes requests so it does not make a single-slot server faster. For parallelizing, give llama.cpp more slots (`--parallel 2 --kv-unified`) and raise `maxConcurrent` to match.
- llama.cpp keeps idle conversations in RAM (`--cache-ram`, 8192 MiB by default), which makes switching between them cheap until that space fills up. With many or very long sessions and RAM to spare, raise it, for example `--cache-ram 32768`. Without RAM to spare, use `finishFirst`.
- Waiting time is not counted by the adapter's `streamIdleTimeoutMs` because the adapter is not called until the slot is acquired. You still need `streamIdleTimeoutMs` large enough for your prompt processing time (see the `llm-pi-ai` provider settings).
- A queued request is cancelled through its abort signal, which is what dsh does when you stop a turn. A caller that only drops the stream keeps its place in the queue, and its request is still sent when a slot frees.
- If you change the gate's settings while dsh runs, requests that are waiting or in flight keep their place and the new limits apply from then on. A change of `finishFirst` applies once nothing of that provider is running or waiting. If you take a provider out of the gate, its waiting requests are sent at once.
- Requires the `llm` service; hooks the `llm/stream` waterfall, so it covers every model request in the host: agents, subagents, compaction, and title generation.
- dsh 0.2 added `maxActiveSubagents` (dsh-subagent, default 8). It counts live subagents only, refuses new ones instead of queueing them, and does not count the main agent or compaction. It works fine next to this gate, which limits the model requests themselves.

## License

MIT
