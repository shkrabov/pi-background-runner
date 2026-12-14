# Pi Processes Local

Local Linux background shell tools, tested on Pi SDK 1.8.0. Start work that can run across turns, wait briefly for readiness or completion, and receive outcomes without polling. [SPEC.md](SPEC.md) defines the current API.

Use foreground bash for quick commands or immediate dependencies. Use these tools for work that can continue across turns, including long-lived development/artifact servers.

## Installation

Use Linux with a readable, unrestricted procfs mounted at `/proc` in Pi's PID namespace, /bin/bash, GNU coreutils and Pi with Node.js 22.19 or newer. The tested host is Pi SDK 1.8.0. New jobs require Pi's active built-in Bash tool. Disabling or replacing it blocks new launches, not stops. This source check does not apply third-party Bash hooks or shell prefixes to process_start. Jobs run with your permissions and inherited environment; this extension is not a sandbox.

For one session, unpack the source tree outside Pi's extension directories and run this from its root:

```sh
pi -e "$PWD/src/index.ts"
```

For automatic discovery, place the whole tree in `~/.pi/agent/extensions/pi-processes-local/` or the trusted project's `.pi/extensions/pi-processes-local/`, then start a new session. Keep `package.json` and the complete `src/` directory, including the watchdog script. Use only one loading method. Pi supplies the runtime peers; the development setup below is not an installation step.

## Five tools

- `process_start`: explicit `/bin/bash -c`, inherited environment, closed stdin. Returns on accepted spawn unless `wait_ms` is positive. A separate `deadline_ms` time-limits the job itself.
- `process_wait`: bounded event-driven wait on 1–16 IDs. Choose `mode:"any"|"all"` and `until:"event"|"terminal"`; default 15 s, maximum 60 s. A single-job `after_event_id` cursor waits for later events. Terminal always satisfies that job's wait, even if no readiness pattern was ever matched.
- `process_inspect`: read-only running + recent jobs or exact state, recent event IDs and evidence for one same-session ID. Optional tail (200 lines/stream, 16 KiB total). Archived jobs are read-only.
- `process_unwatch({ids})`: mute pending and future wakes without signalling any process. Logs, wait and inspect remain available; already dispatched messages cannot be recalled.
- `process_stop`: verified owned process-group TERM → bounded grace → KILL → cleanup verification, including children surviving shell exit. Retires that job's pending wakes; stop itself is quiet.

Results distinguish the job's state from the wait outcome. A wait timeout or abort leaves accepted jobs running. Successful exits report status and exit code. Pattern events identify the configured literal, not surrounding output. Failed, timed-out or unknown jobs can include the last five stderr lines (never a stdout fallback) in a notification or wait result. Set `tail_lines:0` at launch to disable automatic previews for that job, or on a wait to suppress its preview. Request more with a positive `tail_lines`. Output is not redacted: stderr, requested log tails, commands and paths may enter Pi history and the model provider's context.

```text
process · start  Dev server
● running  job-…  0.1s

process · inspect  job-…                         (expanded)
✓ succeeded  job-…  exit 0  4.2s
command: npm run build
cwd: /path/to/project
...
```

No bash interception, global prompt append, context reminders, PTY, SSH, PID adoption, agent delegation, CPU scheduler or automatic execution recovery.

```js
process_start({ command: 'npm run dev', patterns: ['Ready'], wait_ms: 4000 });
// If Ready was not seen before the time limit, the accepted job continues.
process_wait({ ids: ['<job id>'], after_event_id: '<last event id>', wait_ms: 5000 });
process_inspect({ id: '<job id>', tail_lines: 40 });
process_stop({ id: '<job id>' });
```

## When a job wakes the agent

`wake_on` combines these triggers:

| Trigger | Wakes on |
|---|---|
| `pattern` | A configured literal matches. |
| `exit` | Any unrequested terminal, even exit 0, or a critical capture/metadata diagnostic. |
| `failure` | Failed, timed out or unknown terminal, or a critical capture/metadata diagnostic. |

Default: `["exit"]` without literals, `["pattern","exit"]` with literals. Use `["pattern","failure"]` for a milestone script where exit 0 is expected, or `[]` for quiet/manual orchestration. Matching remains independent of wake policy.

**Migration:** rename `timeout_ms` to `deadline_ms`; it does not become `wait_ms`. Replace `notify:"off"` with `wake_on:[]`, or omit `notify:"turn"` for the default. There is no replacement for `notify:"context"`. No `ack` argument.

## Configuration and defaults

One optional **trusted global JSON file**, read at session start/first launch:

```text
$PI_CODING_AGENT_DIR/processes-local.json
# default: ~/.pi/agent/processes-local.json
```

See [`config.example.json`](config.example.json). Nothing installs/copies it or writes global settings. No project-local override. Changes take effect in a new session/runtime; no automatic reload.

| Setting | Default | Validation |
|---|---:|---|
| `maxRunning` | 16 | Integer 1–1024; managed concurrency, **not CPU budget** |
| `retentionDays` | 7 | Integer 1–36500 |
| `maxStorageBytes` | 1073741824 (1 GiB) | Positive safe integer |

Unknown keys, invalid JSON, non-integers, zero and unbounded values fail clearly: **no launch or destructive retention** until corrected. Missing file uses all defaults; omitted keys use their defaults. Inspect/stop of already-owned jobs remain available. No hidden Infinity/unlimited mode.

## Logs, cache and retention

All private raw logs, metadata, event journals and outbox files stay under `$PI_CODING_AGENT_DIR/process-jobs` (default `~/.pi/agent/process-jobs`), **not the plugin repository or `/tmp`**. Tests use temporary HOME/agent directories. There is no per-job cap. Raw output is saved while the shared budget and disk space permit; previews are bounded. Disk/capture failures are reported, and slow host I/O can backpressure capture. Logs and commands can contain secrets.

There is no accepted-record lifetime cap. The runtime and adapter keep roughly 128 recent records, plus any protected running/starting/cleanup-incomplete authority. Cache pressure never refuses launches. Only managed-concurrency capacity does. Clean evictions are read-only historical records; new IDs have direct per-session disk indexes. Default listing does not load history.

During capture Pi checks shared usage across sessions and filesystem free space periodically, not on every write. If the budget is reached or free space falls to 16 MiB, it tries to expire safe archives first. If pressure remains, log writing pauses, not the command or live pattern matching. Output during the pause is discarded. Free disk space or reduce process archive usage to let writing resume automatically. Don't remove live job files. The process may outlive available log space; if active files alone exceed the budget you may need to stop selected jobs first.

Pi reports pause and recovery without requesting an extra model turn. The agent sees the notices in subsequent context. Saved files contain only captured bytes, not gap markers; check `process_inspect` for the persistent incomplete status and bytes lost. Neither resuming nor a successful exit restores missing data. A full disk can prevent metadata updates too.

Retention runs on storage pressure, on `session_start`, then every 24 hours on an unref'ed session timer, cleared on shutdown. No daemon or model calls. Policy is **age OR quota**: delete eligible completed bundles older than 7 days; over 1 GiB, delete oldest eligible completed bundles even when younger. Remove whole bundles (raw logs, metadata, journal, related outbox event files/job index), never truncate raw logs. Quota uses logical file sizes across the process-jobs tree, not filesystem allocation; it is a soft snapshot limit, not an output-rate cap.

Eligibility requires terminal state, clean verified cleanup and a terminal/outbox-settled fence. Running/startup/unknown/incomplete cleanup and pending or uncertain delivery are protected. Pre-upgrade bundles lacking that fence are conservatively protected too. The sweep can therefore leave storage above quota and emits one bounded UI warning without waking the model. Matching session lookup indexes expire with their jobs; branch bookkeeping may remain; an expired ID returns `not_found`, without dead log links.

A shared `.retention-lock` directory serializes sweepers across sessions. A crash-stale lock fails closed (UI warning); only remove it manually after confirming no sweep is active. Rename establishes expiry; interrupted `.expired` deletion finishes on a subsequent successful sweep. New launches lack the settled fence and cannot be collected by another session. Retention never signals a process or trusts persisted PID authority.

## Ownership and events

Processes are session/runtime owned. Reload, session replacement and exit request group cleanup; historical metadata never authorizes signals. Branch divergence irreversibly retires delivery, not current process cleanup authority. Intentional daemonization/setsid escape, machine failure and a killed/unavailable crash watchdog are outside the guarantee.

**Loss of process visibility:** If Pi cannot verify the process table, new jobs are refused. If access is lost later, `cleanup=unknown` means a command may still be running. Restore access and retry `process_stop` with the same job ID before leaving the session. The crash watchdog also needs procfs and a working Node executable.

**Identity boundary:** descendants that clear the inherited ownership marker (`env -i`, privilege transitions) and outlive every recorded identity can become unverifiable even in the same group. The plugin refuses to signal and reports incomplete cleanup. Such trees need their own service lifecycle/manual cleanup.

Patterns are case-sensitive literals, never regex or stop conditions. Default is once per literal per stream. Readiness is an observation, not a health guarantee.

An exact direct result can avoid a duplicate wake: Pi must persist the outer tool result and later a normal assistant response on the same branch before compaction removes it. A nested call alone or a job list is not a receipt. A successful short text-only codemode result may carry an explicit terminal-outcome footer; only the persisted matching outer text counts. Errors and SDK-truncated results keep wakes eligible. Ordinary output such as `{"truncated":false}` does not invalidate a receipt. A busy agent may receive its first notification only after returning to idle; this delay alone does not indicate a retry. Already-inserted notifications are not inserted again even if the model errors. Transcript evidence never proves model action.

Independent events can reach the agent even during a notification-triggered turn: the next safe idle boundary reconciles history, then sends a batch of at most 8 KiB. A successful turn with confirmed transcript progress can drain more independent batches without new input. Derived and repeat wakes have separate budgets; repeat spill does not drain by itself. Abort, provider error or missing progress pauses automatic wakes. Tools report the reason; an accepted user reply can resume pending delivery. The 64-pending-row budget favors terminal events, and oversize/full outbox errors remain visible with job outcome/logs still inspectable when storage permits.

Hot delivery uses an active index/cache, not a readdir/parse of all history at each record/boundary. Accepted/retired files stay on disk until retention; per-job evidence is an explicit direct lookup. A cold runtime never replays old delivery or adopts PID authority. A legacy outbox without an active index has one compatibility scan, not repeated boundary scans. Storage checks scan file sizes separately from delivery.

## Removal

Stop owned jobs and verify cleanup before removing the extension. Resolve unknown cleanup in the original runtime first. For a one-session load, quit Pi; for discovery, remove only this extension's directory after exiting Pi. Uninstalling does not erase logs or session history. With all Pi sessions closed and no jobs left, review the process-jobs directory under the agent directory and remove it only if you intend to discard all sessions' process archives. The optional processes-local.json settings file is separate. Pi transcripts and provider-side history are not deleted by log retention.

## Development

```sh
npm run setup             # pinned devdeps + local symlinks to installed host peers
npm test
npm run typecheck
npm run test:host          # actual Pi SDK, env -i, temp HOME/agentdir, offline fake provider
```

Run setup only in a development copy. It replaces that copy's `node_modules`, downloads locked dev dependencies from npm and links peers from a local Pi SDK. If the launcher is not on PATH or is a standalone binary, set `PI_PACKAGE_ROOT` to the directory containing the SDK's `@earendil-works/pi-coding-agent` package.json. The SDK and its peers must be available on disk. Setup does not write to the SDK. See [SPEC.md](SPEC.md) for the delivery contract.

The offline SDK suite uses a fake provider and temporary HOME/agent state. It verifies real persisted tool results and custom messages, compaction, spill across three or more wake batches, and abort/error/no-progress barriers. A missing or unknown host signal cannot establish delivery progress; the implementation conservatively holds the chain rather than retrying. No provider payload inspection or exactly-once model execution guarantee.
