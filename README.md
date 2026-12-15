# Pi Background Runner

**Run commands in the background while Pi keeps working.**

Start a build, run tests, or bring up a dev server. Pi can pick up where it left off when a command finishes, fails, or prints a line like `Ready`. No polling loop needed.

## Why I built it

I got tired of watching my agent start a server, wait a few seconds, check the logs, wait a few more seconds, and check again. Especially when it had plenty of other work to do.

I looked at more than ten background process extensions for Pi. I liked being able to leave a build running and have the agent come back when it finished. For a dev server, though, I needed the opposite: the agent had to know when it could start testing **while the server was still running**.

And when a twenty-minute build failed, I wanted Pi to know where to find the original output. Sometimes the last five lines just tell you that the build failed.

Background Runner puts those pieces together in five tools and leaves Pi’s built-in Bash alone for everyday commands.

## Try it

Already using Pi on Linux? On a standard setup, there’s nothing else to install or configure.

Try it for one session:

```sh
pi -e npm:pi-background-runner
```

Install it across projects:

```sh
pi install npm:pi-background-runner
```

## How it works

Suppose you ask Pi:

> Start the dev server and find out why the authentication tests are failing. While the server starts, check how the tests create a user.

Here’s one way that could play out:

```text
Pi                                      Background Runner
 │                                              │
 ├── Start the dev server ─────────────────────►│
 │                                              ├── Watch for “Ready”
 ├── Read the authentication tests              │
 ├── Check the test user setup                  │
 │◄────────────────────────────── Server ready ─┤
 ├── Run the tests ────────────────────────────►│
 ├── Review token validation                    │
 │◄────────────────────── Tests failed: 401 ────┤
 ├── Request the server’s recent stderr ───────►│
 │◄───────────────────────────── Token expired ─┤
 └── Fix the test fixture and rerun the tests   │
```

The test reported a `401`. The clue was in **another process’s log**. Pi can go straight to that server’s output and rerun the tests against the same running instance.

## Five tools for the agent

| Tool | What Pi can do |
| --- | --- |
| `process_start` | Start a command, choose which events deserve attention, and optionally set a deadline. |
| `process_wait` | Wait for an event or for any or all of several jobs to finish. A wait timeout leaves the jobs running. |
| `process_inspect` | Check a job’s state, read recent output, or find the separate stdout and stderr logs. |
| `process_unwatch` | Silence notifications without stopping the job. |
| `process_stop` | Stop a process group and check whether anything survived. |

You don’t need to remember the tool names. Tell Pi what can run in parallel and when you want it to come back.

## Things to try

**React before a command exits.** “When the server prints `Listening on port 3000`, run the smoke tests.” Pi can watch for a literal string in either output stream. For a service that needs a health check, ask Pi to make a request once the message appears.

**Take whichever result comes first.** “Run the client and server test suites in parallel. Start investigating whichever finishes first.” Pi can work on one result while the other suite is still running.

**Keep a watcher quiet.** “Start the file watcher. Once it’s ready, only come back if it fails.” If you later decide to keep the watcher running without further interruptions, Pi can mute it for the rest of the session.

**Investigate a noisy build.** “Find the first compiler error, not the summary at the end.” Pi gets the exit status and, on failure, a short stderr excerpt. It can search the saved log without putting thousands of lines into the conversation.

<details>
<summary><strong>Configuration</strong></summary>

To change the defaults, create `~/.pi/agent/processes-local.json`. If you set `PI_CODING_AGENT_DIR`, put the file in that directory instead. Start a new Pi session after editing it.

```json
{
  "maxRunning": 16,
  "retentionDays": 7,
  "maxStorageBytes": 1073741824
}
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `maxRunning` | 16 | Maximum concurrent jobs per runtime (1–1024). |
| `retentionDays` | 7 | Age after which completed jobs are eligible for cleanup (1–36500 days). |
| `maxStorageBytes` | 1 GiB | Soft storage budget shared across sessions, in bytes. Older completed jobs may be removed sooner to make room. |

All settings are optional. Use positive integers. Invalid settings or unknown keys block new launches and automatic cleanup until corrected.

</details>

<details>
<summary><strong>Good to know</strong></summary>

**Compatibility.** Linux with `/proc`, Bash, GNU coreutils, and Node.js 22.19+. Minimal containers may lack these tools or restrict access to the process table.

**Sessions and cleanup.** Jobs belong to the Pi session that started them. Reloading, switching sessions, or quitting Pi requests cleanup. If Pi reports `cleanup=unknown`, the command may still be running. Restore access to `/proc` and retry `process_stop` with the same job ID before leaving the session. Processes that detach into a different session may escape cleanup.

**Notifications and model usage.** A notification can trigger another model turn and incur provider charges. By default, Pi wakes on exit and, if you supplied patterns, on a match. Ask Pi to notify you only on failure, or to run quietly. Muting notifications does not stop the command.

**Permissions.** Commands run locally via `/bin/bash -c` with Pi’s permissions and inherited environment. Disabling Pi’s `bash` tool blocks new launches. An active replacement is allowed, but jobs still run locally, not through the replacement’s sandbox or remote executor. Bash-specific permission hooks and shell prefixes do not automatically apply to `process_start`. If you rely on them, review your rules before enabling this extension.

**Privacy.** Commands and output can contain secrets. Logs are stored locally under `~/.pi/agent/process-jobs/` (or `$PI_CODING_AGENT_DIR/process-jobs/`). Failure excerpts and output the agent requests can enter the conversation and reach your model provider. A pattern notification identifies the match without including surrounding output.

**Storage.** Pi checks usage periodically, so the budget can be exceeded temporarily. Under pressure it removes eligible completed jobs first. If space is still tight, it pauses log recording and reports the gap. The command keeps running and pattern matching continues. Recording resumes automatically when space is available. Output produced during the pause cannot be recovered.

**Removal.** Stop running jobs and verify cleanup first. For a one-session trial, quit Pi. For an npm installation, run `pi remove npm:pi-background-runner`. If you installed from GitHub instead, run `pi remove git:github.com/shkrabov/pi-background-runner`. Removing the extension leaves its settings and logs behind. Once all sessions are closed and no jobs remain, you can delete `processes-local.json` and `process-jobs/` from the agent directory if you no longer need them. This does not erase Pi transcripts or provider history.

</details>
