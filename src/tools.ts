/**
 * Pi tool contracts for the explicit background process manager.
 *
 * Four tools: start, bounded wait, inspect and stop.
 * Every tool declares an `outputSchema` and returns both model-facing text and
 * `structuredContent`; text always carries the opaque job id, execution state
 * and the absolute stdout/stderr log paths, and terminal text also carries
 * status/exit/signal/cause. Model-facing text is never the only carrier.
 *
 * This module owns no processes, files, prompts or context. It validates the
 * raw tool input, then delegates to `ProcessToolHost`.
 */
import {
  defineTool,
  type AgentToolResult,
  type ExtensionToolContext,
  type ToolDefinition,
} from "@earendil-works/pi-coding-agent";
import { Type, type Static, type TSchema } from "typebox";
import { createHash } from "node:crypto";
import { Text, truncateToWidth } from "@earendil-works/pi-tui";
import { renderEventLine } from "./delivery.ts";
import type { ProcessEvent, Evidence } from "./delivery-contract.ts";

export const MAX_PATTERNS = 8;
export const MAX_PATTERN_BYTES = 256;
export const MAX_LABEL_BYTES = 160;
export const MAX_COMMAND_BYTES = 64 * 1024;
export const MAX_CWD_BYTES = 4096;
export const DEFAULT_COOLDOWN_MS = 10_000;
export const MIN_COOLDOWN_MS = 1_000;
export const MAX_COOLDOWN_MS = 86_400_000;
export const MAX_TAIL_LINES = 200;
export const MAX_PREVIEW_BYTES = 16 * 1024;

// --------------------------------------------------------------- schemas

const NotifyModeSchema = Type.Union([
  Type.Literal("turn"),
  Type.Literal("context"),
  Type.Literal("off"),
]);

const ExecutionStateSchema = Type.Union([
  Type.Literal("starting"),
  Type.Literal("running"),
  Type.Literal("succeeded"),
  Type.Literal("failed"),
  Type.Literal("stopped"),
  Type.Literal("timed_out"),
  Type.Literal("unknown"),
]);

const CaptureStatusSchema = Type.Union([
  Type.Literal("complete"),
  Type.Literal("incomplete"),
  Type.Literal("unknown"),
]);

const CleanupStatusSchema = Type.Union([
  Type.Literal("complete"),
  Type.Literal("incomplete"),
  Type.Literal("unknown"),
  Type.Literal("not_needed"),
]);

const CauseSchema = Type.Union([
  Type.Literal("natural"),
  Type.Literal("stop"),
  Type.Literal("timeout"),
  Type.Literal("signal"),
  Type.Null(),
]);

const NullableInteger = Type.Union([Type.Integer(), Type.Null()]);
const NullableNumber = Type.Union([Type.Number(), Type.Null()]);
const NullableString = Type.Union([Type.String(), Type.Null()]);

const WakeAtom = Type.Union([Type.Literal("pattern"), Type.Literal("exit"), Type.Literal("failure")]);
export type WakeAtom = Static<typeof WakeAtom>;
export const MAX_WAIT_MS = 60_000;
const WaitMs = Type.Integer({ minimum: 0, maximum: MAX_WAIT_MS });

const StartParameters = Type.Object(
  {
    command: Type.String({
      description:
        "Shell command, run as /bin/bash -c with the session environment and closed stdin. Its full output goes to the returned log files.",
    }),
    cwd: Type.Optional(
      Type.String({
        description: "Working directory relative to the current cwd, or absolute. Default: session cwd.",
      }),
    ),
    label: Type.Optional(Type.String({ description: "Short human label for later inspection." })),
    deadline_ms: Type.Optional(
      Type.Integer({ minimum: 1, maximum: 2_147_483_647, description: "Lifetime deadline from acceptance; not a wait timeout." }),
    ),
    wait_ms: Type.Optional(WaitMs),
    tail_lines: Type.Optional(Type.Integer({ minimum: 0, maximum: MAX_TAIL_LINES })),
    wake_on: Type.Optional(Type.Array(WakeAtom, {
      maxItems: 3,
      description: "Automatic wake triggers. Default [exit], or [pattern,exit] with literals. failure excludes exit 0; exit and failure include critical capture/metadata diagnostics. [] disables wakes, not event recording.",
    })),
    patterns: Type.Optional(
      Type.Array(Type.String(), {
        maxItems: MAX_PATTERNS,
        description:
          "Case-sensitive literal substrings to report once each. Not regex. Matching never stops the job.",
      }),
    ),
    repeat: Type.Optional(
      Type.Boolean({ description: "Report further occurrences of each pattern with a cooldown." }),
    ),
    cooldown_ms: Type.Optional(
      Type.Integer({
        minimum: MIN_COOLDOWN_MS,
        maximum: MAX_COOLDOWN_MS,
        description: "Repeat-mode cooldown in ms (default 10000, minimum 1000).",
      }),
    ),
  },
  { additionalProperties: false },
);

const InspectParameters = Type.Object(
  {
    id: Type.Optional(
      Type.String({ description: "Job id. Omit to list compact records of this runtime." }),
    ),
    tail_lines: Type.Optional(
      Type.Integer({
        minimum: 0,
        maximum: MAX_TAIL_LINES,
        description: `Bounded log tail per stream (0-${MAX_TAIL_LINES}, default 0). Total preview is capped at 16 KiB.`,
      }),
    ),
    stream: Type.Optional(
      Type.Union([Type.Literal("stdout"), Type.Literal("stderr"), Type.Literal("both")], {
        description: "Streams included in the preview (default both).",
      }),
    ),
  },
  { additionalProperties: false },
);

const WaitParameters = Type.Object({
  ids: Type.Array(Type.String(), { minItems: 1, maxItems: 16 }),
  mode: Type.Optional(Type.Union([Type.Literal("any"), Type.Literal("all")])),
  until: Type.Optional(Type.Union([Type.Literal("event"), Type.Literal("terminal")])),
  wait_ms: Type.Optional(Type.Integer({ minimum: 1, maximum: MAX_WAIT_MS })),
  after_event_id: Type.Optional(Type.String({ description: "Single-job cursor; consider events strictly after this ID. Existing terminal state always satisfies the wait." })),
  tail_lines: Type.Optional(Type.Integer({ minimum: 0, maximum: MAX_TAIL_LINES })),
}, { additionalProperties: false });

const StopParameters = Type.Object(
  {
    id: Type.String({
      description: "Id of a job owned by this session and runtime. Returns terminal status and cleanup health.",
    }),
  },
  { additionalProperties: false },
);

const JobViewSchema = Type.Object(
  {
    id: Type.String(),
    runtimeId: Type.String(),
    command: Type.String(),
    cwd: Type.String(),
    label: NullableString,
    state: ExecutionStateSchema,
    exitCode: NullableInteger,
    signal: NullableString,
    cause: CauseSchema,
    startedAt: Type.Number(),
    endedAt: NullableNumber,
    deadlineAt: NullableNumber,
    pid: NullableInteger,
    pgid: NullableInteger,
    stdoutPath: Type.String(),
    stderrPath: Type.String(),
    jobDir: Type.String(),
    logPause: Type.Optional(Type.String()),
    logBytesLost: Type.Optional(Type.Integer()),
    captureStatus: CaptureStatusSchema,
    captureBytes: Type.Object({
      stdout: Type.Integer(),
      stderr: Type.Integer(),
    }),
    captureDiagnostics: Type.Array(
      Type.Object({
        stream: Type.String(),
        code: Type.String(),
        atOffset: Type.Integer(),
        at: Type.Number(),
      }),
    ),
    cleanupStatus: CleanupStatusSchema,
    controlAvailable: Type.Boolean(),
    controlReason: NullableString,
    pendingEvents: Type.Integer(),
    historical: Type.Boolean(),
    wakeOn: Type.Optional(Type.Array(WakeAtom)),
    terminalEventId: Type.Optional(Type.String()),
  },
  { additionalProperties: false },
);

const PreviewSchema = Type.Object(
  {
    stdout: Type.String(),
    stderr: Type.String(),
    truncated: Type.Boolean(),
  },
  { additionalProperties: false },
);

const NotificationsSchema = Type.Object(
  {
    mode: NotifyModeSchema,
    recorded: Type.Integer(),
    pending: Type.Integer(),
    accepted: Type.Integer(),
    retired: Type.Integer(),
  },
  { additionalProperties: false },
);

const ErrorSchema = Type.Object(
  {
    code: Type.String(),
    message: Type.String(),
  },
  { additionalProperties: false },
);

export const ProcessResultSchema = Type.Object(
  {
    ok: Type.Boolean(),
    operation: Type.Union([
      Type.Literal("start"),
      Type.Literal("inspect"),
      Type.Literal("stop"),
      Type.Literal("unwatch"),
      Type.Literal("wait"),
    ]),
    job: Type.Optional(JobViewSchema),
    jobs: Type.Optional(Type.Array(JobViewSchema)),
    preview: Type.Optional(PreviewSchema),
    notifications: Type.Optional(NotificationsSchema),
    warnings: Type.Optional(Type.Array(Type.String())),
    events: Type.Optional(Type.Array(Type.Unsafe<ProcessEvent & { evidence?: Evidence }>({ type: "object" }))),
    wait: Type.Optional(Type.Object({
      outcome: Type.Union([Type.Literal("pattern"), Type.Literal("diagnostic"), Type.Literal("terminal"), Type.Literal("timeout"), Type.Literal("aborted")]),
      elapsedMs: Type.Number(),
      satisfiedIds: Type.Array(Type.String()),
      patternsMatched: Type.Record(Type.String(), Type.Integer()),
      next: Type.String(),
    })),
    previews: Type.Optional(Type.Record(Type.String(), PreviewSchema)),
    held: Type.Optional(Type.Object({ count: Type.Integer(), reason: Type.String() })),
    receiptSchema: Type.Optional(Type.Literal(2)),
    receiptTextSha256: Type.Optional(Type.String()),
    sessionId: Type.Optional(Type.String()),
    runtimeId: Type.Optional(Type.String()),
    observedEventIds: Type.Optional(Type.Array(Type.String())),
    error: Type.Optional(ErrorSchema),
  },
  { additionalProperties: false },
);

export type JobView = Static<typeof JobViewSchema>;
export type ProcessPreview = Static<typeof PreviewSchema>;
export type ProcessNotifications = Static<typeof NotificationsSchema>;
export type NotifyMode = Static<typeof NotifyModeSchema>;
export type ProcessResult = Static<typeof ProcessResultSchema>;
export type OperationError = Static<typeof ErrorSchema>;

// ----------------------------------------------------------- host boundary

export interface StartInput {
  command: string;
  cwd?: string;
  label?: string;
  deadline_ms?: number;
  wait_ms?: number;
  tail_lines?: number;
  wake_on?: WakeAtom[];
  patterns?: string[];
  repeat?: boolean;
  cooldown_ms?: number;
}

export type WaitInput = Static<typeof WaitParameters>;

export interface InspectInput {
  id?: string;
  tail_lines?: number;
  stream?: "stdout" | "stderr" | "both";
}

export interface StopInput {
  id: string;
}

export interface ToolCallInfo {
  /** Raw Pi tool call id; `<parent>/<n>` for nested codemode calls. */
  toolCallId: string;
  signal: AbortSignal | undefined;
  ctx: ExtensionToolContext;
}

/** Implemented by src/adapter.ts. Tool modules only format and validate. */
export interface ProcessToolHost {
  start(input: StartInput, call: ToolCallInfo): Promise<ProcessResult>;
  inspect(input: InspectInput, call: ToolCallInfo): Promise<ProcessResult>;
  wait(input: WaitInput, call: ToolCallInfo): Promise<ProcessResult>;
  stop(input: StopInput, call: ToolCallInfo): Promise<ProcessResult>;
  unwatch(input: {ids:string[]}, call: ToolCallInfo): Promise<ProcessResult>;
}

// ------------------------------------------------------------- validation

export class ToolInputError extends Error {
  readonly code = "validation";
  constructor(message: string) {
    super(message);
    this.name = "ToolInputError";
  }
}

const SAFE_JOB_ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const CONTROL_CHARS = /[\u0000-\u001F\u007F-\u009F]/;

function bytes(value: string): number {
  return Buffer.byteLength(value, "utf8");
}

function rejectUnknownKeys(value: Record<string, unknown>, allowed: readonly string[]): void {
  for (const key of Object.keys(value)) {
    if (!allowed.includes(key)) throw new ToolInputError(`unknown input property: ${key}`);
  }
}

/**
 * Validate semantics the JSON schema cannot express (UTF-8 byte limits,
 * non-empty literals, path shape). Pi may coerce arguments and tool-call hooks
 * can mutate them, so this runs again immediately before any spawn.
 */
export function validateStartInput(input: StartInput): StartInput {
  if (typeof input !== "object" || input === null) throw new ToolInputError("input is required");
  rejectUnknownKeys(input as unknown as Record<string, unknown>, [
    "command",
    "cwd",
    "label",
    "deadline_ms", "wait_ms", "tail_lines", "wake_on",
    "patterns",
    "repeat",
    "cooldown_ms",
  ]);
  if (typeof input.command !== "string" || input.command.length === 0) {
    throw new ToolInputError("command must be a non-empty string");
  }
  if (bytes(input.command) > MAX_COMMAND_BYTES) {
    throw new ToolInputError(`command must be at most ${MAX_COMMAND_BYTES} UTF-8 bytes`);
  }
  if (input.command.includes("\u0000")) throw new ToolInputError("command must not contain NUL");

  let cwd: string | undefined;
  if (input.cwd !== undefined) {
    if (typeof input.cwd !== "string" || input.cwd.length === 0) {
      throw new ToolInputError("cwd must be a non-empty string when provided");
    }
    if (bytes(input.cwd) > MAX_CWD_BYTES) throw new ToolInputError("cwd is too long");
    if (CONTROL_CHARS.test(input.cwd)) {
      throw new ToolInputError("cwd must not contain control characters");
    }
    cwd = input.cwd;
  }

  let label: string | undefined;
  if (input.label !== undefined) {
    if (typeof input.label !== "string") throw new ToolInputError("label must be a string");
    label = input.label.replace(/\s+/g, " ").trim();
    if (label.length === 0) label = undefined;
    else if (bytes(label) > MAX_LABEL_BYTES) {
      throw new ToolInputError(`label must be at most ${MAX_LABEL_BYTES} UTF-8 bytes`);
    } else if (CONTROL_CHARS.test(label)) {
      throw new ToolInputError("label must not contain control characters");
    }
  }

  const timeoutMs = input.deadline_ms;
  if (timeoutMs !== undefined) {
    if (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2_147_483_647) {
      throw new ToolInputError("deadline_ms must be a positive integer <= 2147483647");
    }
  }


  let patterns: string[] | undefined;
  if (input.patterns !== undefined) {
    if (!Array.isArray(input.patterns)) throw new ToolInputError("patterns must be an array");
    if (input.patterns.length > MAX_PATTERNS) {
      throw new ToolInputError(`at most ${MAX_PATTERNS} patterns are allowed`);
    }
    const seen = new Set<string>();
    patterns = [];
    for (const raw of input.patterns) {
      if (typeof raw !== "string" || raw.length === 0) {
        throw new ToolInputError("each pattern must be a non-empty string");
      }
      if (bytes(raw) > MAX_PATTERN_BYTES) {
        throw new ToolInputError(`each pattern must be at most ${MAX_PATTERN_BYTES} UTF-8 bytes`);
      }
      if (raw.includes("\u0000")) throw new ToolInputError("patterns must not contain NUL");
      if (seen.has(raw)) continue;
      seen.add(raw);
      patterns.push(raw);
    }
  }

  let wakeOn = input.wake_on;
  if (wakeOn !== undefined && (!Array.isArray(wakeOn) || wakeOn.length > 3 || wakeOn.some((v) => v !== "pattern" && v !== "exit" && v !== "failure"))) {
    throw new ToolInputError("wake_on accepts only pattern, exit, failure");
  }
  wakeOn = [...new Set<WakeAtom>(wakeOn ?? (patterns?.length ? ["pattern", "exit"] : ["exit"]))];
  if (wakeOn.includes("pattern") && !patterns?.length) throw new ToolInputError("wake_on:pattern requires patterns");
  if (wakeOn.includes("exit")) wakeOn = wakeOn.filter((v) => v !== "failure");
  validateWaitMs(input.wait_ms);
  validateInspectInput({ tail_lines: input.tail_lines });
  const repeat = input.repeat ?? false;
  if (typeof repeat !== "boolean") throw new ToolInputError("repeat must be a boolean");
  if (!repeat && input.cooldown_ms !== undefined) {
    throw new ToolInputError("cooldown_ms only applies when repeat is true");
  }
  let cooldownMs: number | undefined;
  if (input.cooldown_ms !== undefined) {
    if (
      !Number.isInteger(input.cooldown_ms) ||
      input.cooldown_ms < MIN_COOLDOWN_MS ||
      input.cooldown_ms > MAX_COOLDOWN_MS
    ) {
      throw new ToolInputError(
        `cooldown_ms must be an integer between ${MIN_COOLDOWN_MS} and ${MAX_COOLDOWN_MS}`,
      );
    }
    cooldownMs = input.cooldown_ms;
  }

  return {
    command: input.command,
    ...(cwd === undefined ? {} : { cwd }),
    ...(label === undefined ? {} : { label }),
    ...(timeoutMs === undefined ? {} : { deadline_ms: timeoutMs }),
    wake_on: wakeOn, wait_ms: input.wait_ms ?? 0, tail_lines: input.tail_lines,
    ...(patterns === undefined ? {} : { patterns }),
    ...(repeat ? { repeat: true } : {}),
    ...(cooldownMs === undefined ? {} : { cooldown_ms: cooldownMs }),
  };
}

export function validateInspectInput(input: InspectInput): InspectInput {
  if (typeof input !== "object" || input === null) throw new ToolInputError("input is required");
  rejectUnknownKeys(input as unknown as Record<string, unknown>, ["id", "tail_lines", "stream"]);
  let id: string | undefined;
  if (input.id !== undefined) {
    if (typeof input.id !== "string" || !SAFE_JOB_ID.test(input.id)) {
      throw new ToolInputError("id must be a safe opaque job id");
    }
    id = input.id;
  }
  let tailLines: number | undefined;
  if (input.tail_lines !== undefined) {
    if (
      !Number.isInteger(input.tail_lines) ||
      input.tail_lines < 0 ||
      input.tail_lines > MAX_TAIL_LINES
    ) {
      throw new ToolInputError(`tail_lines must be an integer between 0 and ${MAX_TAIL_LINES}`);
    }
    tailLines = input.tail_lines;
  }
  let stream: InspectInput["stream"];
  if (input.stream !== undefined) {
    if (input.stream !== "stdout" && input.stream !== "stderr" && input.stream !== "both") {
      throw new ToolInputError("stream must be stdout, stderr or both");
    }
    stream = input.stream;
  }
  return {
    ...(id === undefined ? {} : { id }),
    ...(tailLines === undefined ? {} : { tail_lines: tailLines }),
    ...(stream === undefined ? {} : { stream }),
  };
}

function validateWaitMs(ms: number | undefined) {
  if (ms !== undefined && (!Number.isInteger(ms) || ms < 0 || ms > MAX_WAIT_MS)) {
    throw new ToolInputError(`wait_ms must be an integer between 0 and ${MAX_WAIT_MS}`);
  }
}

export function validateWaitInput(input: WaitInput): Required<Pick<WaitInput, "ids" | "mode" | "until" | "wait_ms">> & WaitInput {
  if (!input || typeof input !== "object") throw new ToolInputError("input is required");
  rejectUnknownKeys(input as unknown as Record<string, unknown>, ["ids", "mode", "until", "wait_ms", "after_event_id", "tail_lines"]);
  if (!Array.isArray(input.ids) || input.ids.length < 1 || input.ids.length > 16
    || input.ids.some((id) => typeof id !== "string" || !SAFE_JOB_ID.test(id)) || new Set(input.ids).size !== input.ids.length) {
    throw new ToolInputError("ids must contain 1..16 distinct job IDs");
  }
  if (input.mode !== undefined && input.mode !== "any" && input.mode !== "all") throw new ToolInputError("mode must be any or all");
  if (input.until !== undefined && input.until !== "event" && input.until !== "terminal") throw new ToolInputError("until must be event or terminal");
  if (input.after_event_id !== undefined && (input.ids.length !== 1 || typeof input.after_event_id !== "string" || !SAFE_JOB_ID.test(input.after_event_id))) {
    throw new ToolInputError("after_event_id requires one job and a valid event ID");
  }
  validateWaitMs(input.wait_ms);
  validateInspectInput({ tail_lines: input.tail_lines });
  if (input.wait_ms === 0) throw new ToolInputError("process_wait needs positive wait_ms; use process_inspect for a snapshot");
  return { ...input, mode: input.mode ?? "any", until: input.until ?? "event", wait_ms: input.wait_ms ?? 15_000 };
}

export function validateStopInput(input: StopInput): StopInput {
  if (typeof input !== "object" || input === null) throw new ToolInputError("input is required");
  rejectUnknownKeys(input as unknown as Record<string, unknown>, ["id"]);
  if (typeof input.id !== "string" || !SAFE_JOB_ID.test(input.id)) {
    throw new ToolInputError("id must be a safe opaque job id");
  }
  return { id: input.id };
}

// ------------------------------------------------------------ text output

function terminalLine(job: JobView): string {
  const parts = [
    `job ${job.id}`,
    `state=${job.state}`,
    `exit=${job.exitCode === null ? "none" : String(job.exitCode)}`,
    `signal=${job.signal ?? "none"}`,
    `cause=${job.cause ?? "none"}`,
    ...(job.terminalEventId ? [`terminal_event=${job.terminalEventId}`] : []),
  ];
  return parts.join(" ");
}

function cleanupLine(job: JobView): string {
  const loss = job.logBytesLost ? ` LOG GAP: ${job.logBytesLost} bytes discarded` : "";
  const pause = job.logPause ? ` (log writing paused: ${job.logPause})` : "";
  return `cleanup=${job.cleanupStatus} capture=${job.captureStatus}${loss}${pause}`;
}

function jobDetailLines(job: JobView): string[] {
  return [
    terminalLine(job),
    `command: ${job.command.replace(/\n/g, "\\n")}`,
    `cwd: ${job.cwd}`,
    `deadline: ${job.deadlineAt === null ? "none" : new Date(job.deadlineAt).toISOString()}`,
    `stdout: ${job.stdoutPath}`,
    `stderr: ${job.stderrPath}`,
    `logs-dir: ${job.jobDir}`,
    `capture: status=${job.captureStatus} stdout_bytes=${job.captureBytes.stdout} stderr_bytes=${job.captureBytes.stderr}`,
    cleanupLine(job),
    `control: ${job.controlAvailable ? "available" : "unavailable"}${
      job.controlReason ? ` (${job.controlReason})` : ""
    }`,
    `pending_events: ${job.pendingEvents}`,
    ...(job.wakeOn ? [`wake_on=[${job.wakeOn.join(",")}]`] : []),
  ];
}

function previewLines(preview: ProcessPreview): string[] {
  const lines: string[] = [];
  const suffix = preview.truncated ? " (bounded preview)" : "";
  lines.push(`preview stdout${suffix}:`);
  lines.push(preview.stdout.length > 0 ? preview.stdout : "(empty)");
  lines.push(`preview stderr${suffix}:`);
  lines.push(preview.stderr.length > 0 ? preview.stderr : "(empty)");
  return lines;
}

function notificationsLine(notifications: ProcessNotifications | undefined): string | undefined {
  if (!notifications) return undefined;
  return `notifications: mode=${notifications.mode} recorded=${notifications.recorded} pending=${notifications.pending} retired=${notifications.retired} accepted=${notifications.accepted}`;
}

/** Render the model-facing text. Structured output and this text agree. */
export function renderProcessResult(result: ProcessResult): string {
  const lines: string[] = [];
  if (result.error) {
    lines.push(`${result.operation} error [${result.error.code}]: ${result.error.message}`);
  }
  if (result.warnings && result.warnings.length > 0) {
    for (const warning of result.warnings) lines.push(`warning: ${warning}`);
  }
  if (result.job) {
    const job = result.job;
    if (result.operation === "start" && result.ok && !result.warnings?.length && job.captureStatus !== "incomplete") {
      lines.push(`job ${job.id} state=${job.state} deadline=${job.deadlineAt === null ? "none" : new Date(job.deadlineAt).toISOString()}${job.wakeOn ? ` wake_on=[${job.wakeOn.join(",")}]` : ""}`);
      if (job.endedAt !== null) lines.push(terminalLine(job), cleanupLine(job));
      lines.push(`stdout: ${job.stdoutPath}`, `stderr: ${job.stderrPath}`);
    } else {
      lines.push(...jobDetailLines(job));
      const notifications = notificationsLine(result.notifications);
      if (notifications) lines.push(notifications);
    }
    if (result.preview) lines.push(...previewLines(result.preview));
  } else if (result.jobs) {
    lines.push(`jobs: ${result.jobs.length}`);
    if (result.jobs.length === 0) {
      lines.push("(no background jobs in this runtime; use process_inspect with a job id for same-session history)");
    }
    for (const job of result.jobs) {
      if (result.operation === "unwatch" && result.ok) {
        lines.push(`${job.id}: automatic notifications off; ${job.endedAt === null ? "process continues running" : `process already ended (${job.state})`}; pending wakes cleared.`);
        continue;
      }
      if (result.operation === "wait" && result.ok && !result.warnings?.length && !job.historical
        && (result.events ?? []).some(event => event.jobId === job.id && event.kind === "terminal" && event.id === job.terminalEventId)
        && job.captureStatus === "complete" && job.state === "succeeded") {
        // The event below already includes status, cause and both log paths.
        lines.push(`${job.id} ${cleanupLine(job)}`);
        continue;
      }
      lines.push(
        `${job.id} state=${job.state} exit=${job.exitCode === null ? "none" : String(job.exitCode)} signal=${job.signal ?? "none"} ${cleanupLine(job)} stdout=${job.stdoutPath} stderr=${job.stderrPath}${
          job.historical ? " historical=yes" : ""
        }`,
      );
    }
  } else if (!result.error) {
    lines.push(`${result.operation}: ${result.ok ? "ok" : "failed"}`);
  }
  if (result.wait) {
    const { outcome, elapsedMs, patternsMatched, satisfiedIds, next } = result.wait;
    lines.push(`wait=${outcome} (${elapsedMs}ms) satisfied=${satisfiedIds.join(",") || "none"}`);
    for (const [id, count] of Object.entries(patternsMatched)) lines.push(`${id}: ${count ? `patterns matched=${count}` : "no pattern matched"}`);
    lines.push(next);
  }
  if (result.held) lines.push(`held: ${result.held.count} (${result.held.reason})`);
  for (const event of result.events ?? []) {
    const evidence = event.evidence;
    const wake = evidence?.retired ?? (event.notify === "off" ? "off" : evidence?.accepted ?
      (evidence.inBranch?.via === "tool_result" ? "suppressed" : "recorded") : "pending");
    lines.push(renderEventLine(event, Infinity) + ` wake=${wake}` +
      (evidence ? ` in_current_branch=${evidence.inCurrentBranch ?? false} post_entry_assistant_completed=${evidence.postEntryAssistantCompleted ?? "unconfirmed"}` : ""));
  }
  for (const [id, preview] of Object.entries(result.previews ?? {})) lines.push(`logs for ${id}:`, ...previewLines(preview));
  return lines.join("\n");
}

// ------------------------------------------------------- tool definitions

export function receiptTextHash(text: string): string {
  return createHash("sha256").update(text, "utf8").digest("hex");
}

function toToolResult(result: ProcessResult): AgentToolResult<ProcessResult> {
  const text = renderProcessResult(result);
  const details = result.receiptSchema === 2 ? { ...result, receiptTextSha256: receiptTextHash(text) } : result;
  return {
    content: [{ type: "text", text }],
    details,
    structuredContent: details as unknown as AgentToolResult<ProcessResult>["structuredContent"],
    isError: !result.ok,
  };
}

export function createProcessToolDefinitions(
  host: ProcessToolHost,
): Array<ToolDefinition<TSchema, ProcessResult>> {
  return [
    defineTool({
      name: "process_start",
      label: "Start Background Process",
      description: "Launch a session-owned background shell. wait_ms defaults to 0 (return after spawn); positive values wait for pattern, critical diagnostic or terminal. Wait expiry does not kill the job. No stdin/PTY or PID adoption.",
      promptSnippet: "Start background work or a long-lived server",
      promptGuidelines: ["Use process_start for work that can continue across turns; use foreground bash for quick commands or immediate dependencies."],
      parameters: StartParameters,
      outputSchema: ProcessResultSchema,
      ...processRenderers("start"),
      async execute(_toolCallId, params, signal, _onUpdate, ctx) {
        return toToolResult(
          await host.start(params as StartInput, { toolCallId: _toolCallId, signal, ctx }),
        );
      },
    }),
    defineTool({
      name: "process_wait",
      label: "Wait for Background Processes",
      description: "Wait on 1–16 owned jobs (default any event, 15s). Timeout or abort leaves jobs running. Single-job after_event_id waits for a later event; terminal always satisfies.",
      promptSnippet: "Wait briefly for a process event or outcome",
      parameters: WaitParameters,
      outputSchema: ProcessResultSchema,
      annotations: { readOnlyHint: true },
      ...processRenderers("wait"),
      async execute(id, params, signal, _onUpdate, ctx) {
        return toToolResult(await host.wait(params, { toolCallId: id, signal, ctx }));
      },
    }),
    defineTool({
      name: "process_inspect",
      label: "Inspect Background Processes",
      description: "Read-only job state, paths, recent exact events and optional tail (200 lines/stream, 16 KiB total). Omit id to list running+recent jobs. Use process_wait rather than polling.",
      promptSnippet: "Inspect jobs or bounded log tails",
      parameters: InspectParameters,
      outputSchema: ProcessResultSchema,
      annotations: { readOnlyHint: true },
      ...processRenderers("inspect"),
      async execute(_toolCallId, params, signal, _onUpdate, ctx) {
        return toToolResult(
          await host.inspect(params as InspectInput, { toolCallId: _toolCallId, signal, ctx }),
        );
      },
    }),
    defineTool({
      name: "process_stop",
      label: "Stop Background Process",
      description: "Stop an owned process group: verified TERM, bounded grace, then KILL and cleanup verification, including surviving children. Retires notifications without waking the model. Refuses historical/foreign IDs.",
      promptSnippet: "Stop a job with verified group cleanup",
      parameters: StopParameters,
      outputSchema: ProcessResultSchema,
      ...processRenderers("stop"),
      async execute(_toolCallId, params, signal, _onUpdate, ctx) {
        return toToolResult(
          await host.stop(params as StopInput, { toolCallId: _toolCallId, signal, ctx }),
        );
      },
    }),
    defineTool({name:"process_unwatch",label:"Mute Process Notifications",
      description:"Disable pending and future automatic wakes for 1–16 owned jobs. Jobs keep running and remain inspectable. Already dispatched messages cannot be recalled.",
      promptSnippet:"Mute jobs without stopping them", parameters:Type.Object({ids:Type.Array(Type.String(),{minItems:1,maxItems:16,uniqueItems:true})}),outputSchema:ProcessResultSchema,
      async execute(id,params,signal,_onUpdate,ctx){return toToolResult(await host.unwatch(params,{toolCallId:id,signal,ctx}));}
    }),
  ] as unknown as Array<ToolDefinition<TSchema, ProcessResult>>;
}

/** UI-only presentation: the complete result remains in structuredContent. */
function processRenderers(action: "start" | "inspect" | "stop" | "wait"): Pick<ToolDefinition<TSchema, ProcessResult>, "renderCall" | "renderResult"> {
  return {
    renderCall(args, theme) {
      const input = args as Record<string, unknown>;
      const title = typeof input.label === "string" ? input.label : typeof input.id === "string" ? input.id : action === "inspect" ? "running + recent" : "background shell";
      const text = theme.fg("toolTitle", theme.bold(`process · ${action}`)) + "  " + theme.fg("muted", title.replace(/[\x00-\x1f\x7f-\x9f]/g, " "));
      return { render: (width: number) => [truncateToWidth(text, width)], invalidate() {} };
    },
    renderResult(result, { expanded, isPartial }, theme) {
      const data = result.details;
      if (isPartial) return new Text(theme.fg("dim", `${action}…`), 0, 0);
      if (!data) return new Text(theme.fg(result.isError ? "error" : "muted", result.content.filter((part) => part.type === "text").map((part) => part.text).join("\n").split("\n")[0] ?? action), 0, 0);
      const jobs = data.job ? [data.job] : data.jobs ?? [];
      const lines = jobs.map((job) => {
        const duration = Math.max(0, (job.endedAt ?? Date.now()) - job.startedAt);
        const color = job.state === "succeeded" ? "success" : job.state === "failed" || job.state === "unknown" ? "error" : "accent";
        const health = job.logPause ? " · log writing paused · incomplete" : job.logBytesLost ? " · log gap · incomplete" : job.captureStatus === "incomplete" ? " · capture incomplete" : job.endedAt !== null && !["complete", "not_needed"].includes(job.cleanupStatus) ? ` · cleanup ${job.cleanupStatus}` : job.historical ? " · read-only" : "";
        return theme.fg(color, `${job.state === "succeeded" ? "✓" : "●"} ${job.state}`) + theme.fg("muted", `  ${job.id}  ${job.exitCode === null ? "" : `exit ${job.exitCode}  `}${(duration / 1000).toFixed(1)}s`) + theme.fg("warning", health);
      });
      if (!jobs.length && !data.error) lines.push(theme.fg("dim", "No background jobs"));
      if (data.error) lines.unshift(theme.fg("error", `${data.error.code}: ${data.error.message}`));
      if (data.warnings?.length) lines.push(theme.fg("warning", data.warnings.at(-1)!));
      if (expanded) {
        for (const job of jobs) lines.push(...jobDetailLines(job).slice(1).map((line) => theme.fg("dim", line)), ...job.captureDiagnostics.map((d) => theme.fg("warning", `${d.stream}: ${d.code}`)));
        if (data.preview) lines.push(...previewLines(data.preview));
      }
      return expanded ? new Text(lines.join("\n"), 0, 0) : { render: (width: number) => lines.map((line) => truncateToWidth(line, width)), invalidate() {} };
    },
  };
}
