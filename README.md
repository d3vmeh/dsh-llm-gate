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

Queue failures end the turn with the code shown. They are not retried by `dsh-llm-retry`.

## What you will see

The plugin prints a line to the dsh terminal only when a request has to wait:

```
llm-gate: llamacpp session=a61e6e40 queued (depth 1)
llm-gate: llamacpp session=a61e6e40 dispatched after 5730ms
```

`purpose=compaction` or `purpose=session-title` is added for auxiliary requests. Requests that get a slot immediately print nothing.

The desktop app has no terminal. There you can see these lines with `/logs` if you also install [dsh-logbook](https://github.com/d3vmeh/dsh-logbook).

## Notes

- This gate serializes requests so it does not make a single-slot server faster. For parallelizing, give llama.cpp more slots (`--parallel 2 --kv-unified`) and raise `maxConcurrent` to match.
- The queue is first come, first served, so several busy sessions take turns on one slot. llama.cpp keeps idle conversations in RAM (`--cache-ram`, 8192 MiB by default), which makes switching between them cheap. If that space fills up, a switch can make the model read the whole conversation again. With many or very long sessions and RAM to spare, raise it, for example `--cache-ram 32768`.
- Waiting time is not counted by the adapter's `streamIdleTimeoutMs` because the adapter is not called until the slot is acquired. You still need `streamIdleTimeoutMs` large enough for your prompt processing time (see the `llm-pi-ai` provider settings).
- A queued request is cancelled through its abort signal. Dropping the stream without aborting leaves the request queued until a slot frees, at which point it dispatches and is closed immediately.
- Requires the `llm` service; hooks the `llm/stream` waterfall, so it covers every model request in the host: agents, subagents, compaction, and title generation.
- dsh 0.2 added `maxActiveSubagents` (dsh-subagent, default 8). It counts live subagents only, refuses new ones instead of queueing them, and does not count the main agent or compaction. It works fine next to this gate, which limits the model requests themselves.

## License

MIT
