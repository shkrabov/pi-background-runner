/**
 * Pi host adapter for the explicit background process manager.
 *
 * Responsibilities (and nothing else):
 * - lazy session/runtime generation, private per-runtime state directory;
 * - launch ownership anchor from the outer assistant tool-call entry;
 * - map runtime `JobEvent`s to durable `ProcessEvent`s and record them in the
 *   delivery outbox (durable first, transport second);
 * - a fresh delivery port over `ctx.sessionManager.getBranch()`, idle state and
 *   transcript receipts; idle-only custom `followUp` messages, never steering
 *   and never user-message impersonation;
 * - pause/release provenance, causal wake depth and event-driven waits;
 * - `session_tree` retirement, bounded compaction idle probe, shutdown fence;
 * - read-only historical metadata inspection for the same session only.
 *
 * The runtime owns processes, logs, limits and verified group cleanup. The
 * delivery module owns batching, budgets, cooldown, ancestry retirement and
 * transport. This adapter owns host lifecycle and ownership plumbing.
 */
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { loadConfig, type ProcessConfig } from "./config.ts";
import { readPreview } from "./runtime/files.ts";
import { retainJobs, storagePressure } from "./retention.ts";
import { open, readFile, readdir, rm, stat } from "node:fs/promises";
import path from "node:path";
import {
  getAgentDir,
  type ExtensionAPI,
  type ExtensionContext,
} from "@earendil-works/pi-coding-agent";
import {
  createDeliveryModule,
  NOTIFICATION_CUSTOM_TYPE,
  type DeliveryModuleOptions,
} from "./delivery.ts";
import type {
  DeliveryBatch,
  DeliveryModule,
  DeliveryOwner,
  DeliveryPort,
  Evidence,
  HostSnapshot,
  NotifyMode,
  OutboxStore,
  ProcessEvent,
  TranscriptReceipt,
} from "./delivery-contract.ts";
import { FileOutboxStore, atomicWritePrivateFile, ensurePrivateDirectory, resolveRuntimeOutboxDir } from "./outbox.ts";
import type {
  CleanupStatus,
  ExecutionState,
  JobEvent,
  JobRecord,
  ManagerOptions,
  ProcessManager,
  StartRequest,
} from "./runtime/types.ts";
import {
  MAX_PREVIEW_BYTES,
  validateInspectInput,
  validateStartInput,
  validateStopInput, validateWaitInput, receiptTextHash, type WaitInput, type WakeAtom,
  type InspectInput,
  type JobView,
  type ProcessNotifications,
  type ProcessPreview,
  type ProcessResult,
  type ProcessToolHost,
  type StartInput,
  type StopInput,
  type ToolCallInfo,
} from "./tools.ts";

// ---------------------------------------------------------------- boundary

export type ManagerFactory = (options: ManagerOptions) => ProcessManager;
export type DeliveryFactory = (options: DeliveryModuleOptions) => DeliveryModule;
export type OutboxFactory = (directory: string) => OutboxStore;

export interface ProcessHostOptions {
  pi: ExtensionAPI;
  /** Loads `createProcessManager`; never called during discovery. */
  loadManager: () => Promise<ManagerFactory>;
  /** Injectable for tests; defaults to src/delivery.ts. */
  createDelivery?: DeliveryFactory;
  /** Injectable for tests; defaults to FileOutboxStore. */
  createOutbox?: OutboxFactory;
  /** Persistent state root; defaults to Pi's `getAgentDir()`. */
  stateRoot?: string;
  /** Release the abort hold on RPC input. Default false: interactive only. */
  trustRpc?: boolean;
  now?: () => number;
  newRuntimeId?: () => string;
  newJobId?: () => string;
  setTimer?: (callback: () => void, delayMs: number) => unknown;
  clearTimer?: (handle: unknown) => void;
  compactProbe?: { attempts: number; intervalMs: number };
  shutdownTimeoutMs?: number;
  /** Reports adapter-level diagnostics; never throws into the host. */
  onError?: (error: unknown) => void;
}

/** Event handlers registered by src/index.ts. No prompt/context mutation. */
export interface ProcessHost extends ProcessToolHost {
  sessionStart(event: unknown, ctx: ExtensionContext): void;
  sessionShutdown(event: unknown, ctx: ExtensionContext): Promise<void>;
  beforeAgentStart(event: unknown, ctx: ExtensionContext): void;
  agentBeforeSettle(event: { outcome?: 'completed' | 'aborted' | 'error' }, ctx: ExtensionContext): void;
  agentSettled(event: { aborted?: boolean }, ctx: ExtensionContext): Promise<void>;
  input(event: { source?: string }, ctx: ExtensionContext): void;
  sessionTree(event: unknown, ctx: ExtensionContext): Promise<void>;
  sessionCompact(event: unknown, ctx: ExtensionContext): Promise<void>;
  /** Host-level teardown (tests and last-resort cleanup). */
  dispose(): Promise<void>;
}

export class AdapterError extends Error {
  readonly code: string;

  constructor(message: string, code: string) {
    super(message);
    this.code = code;
    this.name = "AdapterError";
  }
}

// ---------------------------------------------------------------- constants

const SAFE_TOKEN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const MAX_ERROR_MESSAGE_BYTES = 600;
const MAX_WARNINGS = 20;
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 15_000;
const DEFAULT_COMPACT_PROBE = { attempts: 6, intervalMs: 250 };
const CONTROL_CHARS = /[\u0000-\u001F\u007F-\u009F]/;
const ANSI_ESCAPE = /\u001b\[[0-9;?]*[ -/]*[@-~]/g;
const OSC_ESCAPE = /\u001b\][^\u0007]*(?:\u0007|\u001b\\)/g;
// The runtime writes `meta.json`; alternate names support older records.
const HISTORICAL_METADATA_FILES = ["meta.json", "metadata.json", "job.json", "record.json"];
const HISTORICAL_TAIL_BYTES = MAX_PREVIEW_BYTES * 2;

// ---------------------------------------------------------------- utilities

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function utf8Bytes(value: string): number {
  return Buffer.byteLength(value, "utf8");
}

/** Truncate on a UTF-8 code point boundary and disclose the truncation. */
function truncateUtf8(value: string, maxBytes: number, marker: string): string {
  if (utf8Bytes(value) <= maxBytes) return value;
  const markerBytes = utf8Bytes(marker);
  if (maxBytes <= markerBytes) return "";
  let used = 0;
  let out = "";
  for (const character of value) {
    const size = utf8Bytes(character);
    if (used + size + markerBytes > maxBytes) break;
    out += character;
    used += size;
  }
  return out ? out + marker : "";
}

function sanitizeInline(value: string): string {
  return value.replace(OSC_ESCAPE, "").replace(ANSI_ESCAPE, "").replace(CONTROL_CHARS, " ").replace(/\s+/g, " ").trim();
}

/** Keep the preview of both streams within one global byte budget. */
function combinePreview(stdout: string, stderr: string, truncated: boolean): ProcessPreview {
  const marker = "\n…[preview truncated]";
  let remaining = MAX_PREVIEW_BYTES;
  const out = truncateUtf8(stdout, remaining, marker);
  remaining -= utf8Bytes(out);
  const err = remaining > 0 ? truncateUtf8(stderr, remaining, marker) : "";
  return {
    stdout: out,
    stderr: err,
    truncated: truncated || out !== stdout || err !== stderr,
  };
}

function sanitizePreview(value: string): string {
  const clean = value
    .replace(OSC_ESCAPE, "")
    .replace(ANSI_ESCAPE, "")
    .replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f-\u009f]/g, "");
  return truncateUtf8(clean, MAX_PREVIEW_BYTES, "\n…[preview truncated]");
}

/** Deterministic delivery-safe token; the raw value is kept where it matters. */
function canonicalToken(value: string, prefix: string): string {
  if (SAFE_TOKEN.test(value)) return value;
  return `${prefix}-${createHash("sha256").update(value, "utf8").digest("hex").slice(0, 32)}`;
}

function readSessionId(ctx: ExtensionContext): string {
  const id = ctx.sessionManager.getSessionId();
  if (typeof id !== "string" || id.length === 0) {
    throw new AdapterError("session manager returned no session id", "disposed");
  }
  return id;
}

function failedState(state: ExecutionState): boolean {
  return state === "failed" || state === "timed_out" || state === "unknown";
}

function eventSequence(id: string): number {
  return Number.parseInt(id.split(":").at(-1) ?? "", 36) || 0;
}

function terminalState(state: ExecutionState): boolean {
  return state !== "starting" && state !== "running";
}

function pendingCount(evidence: readonly Evidence[]): number {
  return evidence.filter((item) => !item.accepted && !item.retired).length;
}

function summarizeEvidence(
  mode: NotifyMode,
  evidence: readonly Evidence[],
): ProcessNotifications {
  return {
    mode,
    recorded: evidence.length,
    pending: pendingCount(evidence),
    accepted: evidence.filter((item) => item.accepted !== undefined).length,
    retired: evidence.filter((item) => item.retired !== undefined).length,
  };
}

function errorCode(error: unknown): string {
  if (error instanceof AdapterError) return error.code;
  const code = (error as { code?: unknown } | undefined)?.code;
  if (typeof code === "string" && /^[A-Za-z0-9._:-]{1,64}$/.test(code)) return code;
  return "internal";
}

function errorMessage(error: unknown): string {
  const raw = error instanceof Error ? error.message : String(error);
  return truncateUtf8(sanitizeInline(raw) || "unknown error", MAX_ERROR_MESSAGE_BYTES, "…");
}

function receiptFromEntry(entry: {
  type: string;
  id: string;
  customType?: unknown;
  details?: unknown;
}): TranscriptReceipt | undefined {
  if (entry.type !== "custom_message" || entry.customType !== NOTIFICATION_CUSTOM_TYPE) {
    return undefined;
  }
  const details = entry.details;
  if (!isRecord(details) || details.schema !== 1) return undefined;
  const { batchId, eventIds } = details;
  if (typeof batchId !== "string" || !Array.isArray(eventIds)) return undefined;
  const ids = eventIds.filter((item): item is string => typeof item === "string");
  if (ids.length === 0) return undefined;
  return { entryId: entry.id, batchId, eventIds: ids };
}

function sleepRace<T>(
  promise: Promise<T>,
  timeoutMs: number,
  setTimer: (callback: () => void, delayMs: number) => unknown,
  clearTimer: (handle: unknown) => void,
): Promise<T | typeof TIMED_OUT> {
  let handle: unknown;
  const timeout = new Promise<typeof TIMED_OUT>((resolve) => {
    handle = setTimer(() => resolve(TIMED_OUT), timeoutMs);
    unrefTimer(handle);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimer(handle));
}

const TIMED_OUT = Symbol("timed-out");

function unrefTimer(handle: unknown): void {
  const unref = (handle as { unref?: () => void } | undefined)?.unref;
  if (typeof unref === "function") {
    try {
      unref.call(handle);
    } catch {
      // Non-Node timers need no unref.
    }
  }
}

// ----------------------------------------------------------- runtime state

class SessionRuntime {
  readonly sessionId: string;
  readonly runtimeId: string;
  readonly runtimeDir: string;
  ctx: ExtensionContext | undefined;
  delivery: DeliveryModule | undefined;
  manager: ProcessManager | undefined;
  managerLoading: Promise<ProcessManager> | undefined;
  disposed = false;
  readonly notifyModes = new Map<string, NotifyMode>();
  readonly policies = new Map<string, { wake: WakeAtom[]; repeat: boolean; patterns: boolean; previewFailure: boolean }>();
  readonly stopping = new Set<string>();
  readonly journal = new Map<string, ProcessEvent[]>();
  readonly matchedPatterns = new Map<string, Set<string>>();
  readonly waiters = new Set<() => void>();
  readonly waitPins = new Map<string, number>();
  outcome?: 'completed' | 'aborted' | 'error';
  spawnDepth = 0;
  coalesceTimer?: { handle: unknown };
  lastStatus?: string;
  warned?: string;
  bashWarning?: string;
  readonly deliveryWarnings = new Set<string>();
  readonly owners = new Map<string, DeliveryOwner>();
  readonly records = new Map<string, JobRecord>();
  readonly jobDirs = new Map<string, string>();
  readonly eventTails = new Map<string, Promise<void>>();
  readonly deliveryFailed = new Set<string>();
  /** Jobs whose launch ancestry left the active branch; retirement is irreversible. */
  readonly retiredJobs = new Set<string>();
  readonly probes = new Set<unknown>();
  retentionTimer?: NodeJS.Timeout;
  requestedBatchId?: string;
  ownRunActive = false;
  /**
   * Interactive/trusted-RPC input was observed but its run has not started yet.
   * The abort hold is released only at the accepted run boundary, so input that
   * another handler consumes never releases it.
   */
  pendingHumanRelease: "interactive" | "trusted-rpc" | undefined;

  constructor(sessionId: string, runtimeId: string, stateRoot: string) {
    this.sessionId = sessionId;
    this.runtimeId = runtimeId;
    this.runtimeDir = path.join(stateRoot, "process-jobs", sessionId, runtimeId);
  }
}

// -------------------------------------------------------------- the adapter

class ProcessHostImpl implements ProcessHost {
  private readonly options: Required<
    Pick<
      ProcessHostOptions,
      | "trustRpc"
      | "stateRoot"
      | "now"
      | "newRuntimeId"
      | "newJobId"
      | "setTimer"
      | "clearTimer"
      | "compactProbe"
      | "shutdownTimeoutMs"
      | "onError"
    >
  > & {
    pi: ExtensionAPI;
    loadManager: () => Promise<ManagerFactory>;
    createDelivery: DeliveryFactory;
    createOutbox: OutboxFactory;
  };

  private session: SessionRuntime | undefined;
  private readonly warnings: string[] = [];
  private hostDisposed = false;
  private config?: ProcessConfig;
  private getConfig(): ProcessConfig { return this.config ??= loadConfig(this.options.stateRoot); }
  private prune(session: SessionRuntime): void {
    for (const [id, record] of session.records) {
      if (session.records.size <= 128) break;
      if (!terminalState(record.state) || !["complete", "not_needed"].includes(record.cleanup.status) || session.eventTails.has(id) || session.waitPins.has(id)) continue;
      session.records.delete(id); session.owners.delete(id); session.jobDirs.delete(id);
      session.notifyModes.delete(id); session.retiredJobs.delete(id); session.deliveryFailed.delete(id);
      session.journal.delete(id); session.policies.delete(id); session.stopping.delete(id); session.matchedPatterns.delete(id);
    }
  }

  constructor(options: ProcessHostOptions) {
    if (!options || typeof options !== "object") {
      throw new AdapterError("adapter options are required", "validation");
    }
    if (!options.pi || typeof options.pi.sendMessage !== "function") {
      throw new AdapterError("options.pi must be the Pi ExtensionAPI", "validation");
    }
    if (typeof options.loadManager !== "function") {
      throw new AdapterError("options.loadManager must load createProcessManager", "validation");
    }
    this.options = {
      pi: options.pi,
      loadManager: options.loadManager,
      createDelivery: options.createDelivery ?? createDeliveryModule,
      createOutbox: options.createOutbox ?? ((directory) => new FileOutboxStore(directory)),
      stateRoot: path.resolve(options.stateRoot ?? getAgentDir()),
      trustRpc: options.trustRpc === true,
      now: options.now ?? Date.now,
      newRuntimeId:
        options.newRuntimeId ??
        (() => `rt-${Date.now().toString(36)}-${randomUUID().replace(/-/g, "").slice(0, 8)}`),
      newJobId:
        options.newJobId ??
        (() => `job-${Date.now().toString(36)}-${randomUUID().replace(/-/g, "").slice(0, 12)}`),
      setTimer: options.setTimer ?? ((callback, delayMs) => setTimeout(callback, delayMs)),
      clearTimer: options.clearTimer ?? ((handle) => clearTimeout(handle as NodeJS.Timeout)),
      compactProbe: options.compactProbe ?? DEFAULT_COMPACT_PROBE,
      shutdownTimeoutMs: options.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS,
      onError: options.onError ?? (() => undefined),
    };
  }

  // ---------------------------------------------------------- public tools

  private requireBuiltinBash(session: SessionRuntime): void {
    const pi = this.options.pi;
    let reason = "Pi could not verify the active Bash tool";
    try {
      if (!pi.getActiveTools().includes("bash")) {
        reason = "Bash is disabled in Pi";
      } else {
        const bash = pi.getAllTools().filter(tool => tool.name === "bash");
        const source = bash.length === 1 ? bash[0].sourceInfo : undefined;
        if (source?.source === "builtin" && source.path === "builtin:bash") {
          session.bashWarning = undefined;
          return;
        }
        reason = "Bash is replaced or its built-in origin cannot be verified";
      }
    } catch { /* Missing host metadata is not evidence of permission. */ }
    const message = reason + "; process_start requires Pi's active built-in Bash. No command was started.";
    if (session.bashWarning !== message && session.ctx?.hasUI) {
      session.bashWarning = message;
      try { session.ctx.ui.notify(message, "warning"); } catch { /* Tool error still reaches the caller. */ }
    }
    throw new AdapterError(message, "bash_unavailable");
  }

  async start(input: StartInput, call: ToolCallInfo): Promise<ProcessResult> {
    try {
      const session = this.requireSession(call.ctx);
      this.requireBuiltinBash(session);
      const normalized = validateStartInput(input);
      const cwd =
        normalized.cwd === undefined ? call.ctx.cwd : path.resolve(call.ctx.cwd, normalized.cwd);
      if (!path.isAbsolute(cwd)) throw new AdapterError("resolved cwd is not absolute", "validation");
      if (call.signal?.aborted) {
        throw new AdapterError("cancelled before spawn; nothing was launched", "cancelled");
      }
      const owner = this.resolveOwner(session, call);
      const delivery = this.ensureDelivery(session);
      const manager = await this.ensureManager(session);
      if (session.disposed) throw new AdapterError("runtime was disposed during start", "disposed");
      if (call.signal?.aborted) {
        throw new AdapterError("cancelled before spawn; nothing was launched", "cancelled");
      }
      const id = this.options.newJobId();
      if (!SAFE_TOKEN.test(id)) throw new AdapterError("generated job id is unsafe", "internal");
      const jobDir = path.join(session.runtimeDir, id);
      // The runtime expects a caller-created private job directory. Prelaunch
      // filesystem failure must launch nothing.
      try {
        await ensurePrivateDirectory(jobDir);
      } catch (error) {
        throw new AdapterError(`cannot create the private job directory: ${errorMessage(error)}`, "prelaunch_fs");
      }
      if (call.signal?.aborted) {
        await rm(jobDir, { recursive: true, force: true }).catch(() => undefined);
        throw new AdapterError("cancelled before spawn; nothing was launched", "cancelled");
      }
      // Tool selection can change while loading the runtime or creating the directory.
      try { this.requireBuiltinBash(session); }
      catch (error) {
        await rm(jobDir, { recursive: true, force: true }).catch(() => undefined);
        throw error;
      }
      const wake = normalized.wake_on ?? [];
      const notify: NotifyMode = wake.length ? "turn" : "off";
      const request: StartRequest = {
        id,
        command: normalized.command,
        cwd,
        jobDir,
        ...(normalized.label === undefined ? {} : { label: normalized.label }),
        ...(normalized.deadline_ms === undefined ? {} : { timeoutMs: normalized.deadline_ms }),
        ...(normalized.patterns === undefined ? {} : { patterns: normalized.patterns }),
        ...(normalized.repeat === true ? { repeat: true } : {}),
        ...(normalized.cooldown_ms === undefined ? {} : { cooldownMs: normalized.cooldown_ms }),
      };
      session.owners.set(id, owner);
      session.notifyModes.set(id, notify);
      session.policies.set(id, { wake, repeat: normalized.repeat === true, patterns: !!normalized.patterns?.length, previewFailure: normalized.tail_lines !== 0 });
      session.jobDirs.set(id, jobDir);
      let record: JobRecord;
      try {
        record = await manager.start(request, {
          onEvent: (event) => this.handleJobEvent(session, event),
          onTerminal: (terminal) => {
            session.records.set(id, terminal);
            void this.flushJobEvents(session, id).then(async () => {
              if (!session.deliveryFailed.has(id) && ["complete", "not_needed"].includes(terminal.cleanup.status) && terminal.state !== "unknown") {
                await atomicWritePrivateFile(path.join(jobDir, "settled.json"), JSON.stringify({ id }));
              }
              this.prune(session);
            }).catch((error) => this.report(error));
          },
          ...(call.signal === undefined ? {} : { signal: call.signal }),
        });
      } catch (error) {
        if (errorCode(error) === "cleanup_unverified") {
          session.stopping.add(id);
          session.notifyModes.set(id, "off");
          const [retained] = await manager.inspect(id);
          if (retained) session.records.set(id, retained);
          this.warn(session, errorMessage(error));
          return this.failure("start", error, retained && this.toView(session, retained, { historical: false, pending: 0 }));
        }
        session.owners.delete(id);
        session.notifyModes.delete(id);
        session.policies.delete(id);
        session.journal.delete(id);
        session.jobDirs.delete(id);
        throw error;
      }
      if (!session.records.has(id)) session.records.set(id, record);
      const indexWrite = atomicWritePrivateFile(path.join(this.options.stateRoot, "process-jobs", session.sessionId, "index", `${id}.json`), JSON.stringify({ runtimeId: session.runtimeId })).catch((error) => this.report(error));
      if (normalized.wait_ms) {
        // Begin the wait at acceptance, in parallel with the historical index write.
        const result = await this.waitFor(session, validateWaitInput({ ids: [id], wait_ms: normalized.wait_ms, tail_lines: normalized.tail_lines }), call, "start");
        await indexWrite;
        return result;
      }
      await indexWrite;
      this.prune(session);
      const evidence = await delivery.inspect(id).catch(() => [] as Evidence[]);
      const latest = session.records.get(id) ?? record;
      const result: ProcessResult = {
        ok: true, operation: "start",
        job: this.toView(session, latest, { historical: false, pending: pendingCount(evidence) }),
        notifications: summarizeEvidence(notify, evidence),
        held: await this.heldStatus(session),
      };
      if (terminalState(latest.state)) this.addEvents(session, result, call, (session.journal.get(id) ?? []).filter((e) => e.kind === "terminal"), evidence);
      void this.updateStatus(session);
      return this.decorate(result);
    } catch (error) {
      return this.failure("start", error);
    }
  }

  async wait(input: WaitInput, call: ToolCallInfo): Promise<ProcessResult> {
    try {
      return await this.waitFor(this.requireSession(call.ctx), validateWaitInput(input), call, "wait");
    } catch (error) {
      return this.failure("wait", error);
    }
  }

  private async waitFor(session: SessionRuntime, input: ReturnType<typeof validateWaitInput>, call: ToolCallInfo, operation: "start" | "wait"): Promise<ProcessResult> {
    const began = this.options.now();
    const ids = input.ids;
    for (const id of ids) {
      if (!session.records.has(id) || !existsSync(session.jobDirs.get(id) ?? "")) {
        throw new AdapterError(`job ${id} is not available in this runtime; use process_inspect for history`, "not_found");
      }
    }
    for (const id of ids) session.waitPins.set(id, (session.waitPins.get(id) ?? 0) + 1);
    try {
      const cursor = input.after_event_id;
      let cursorSeq = 0;
      if (cursor) {
        const id = ids[0];
        const recent = session.journal.get(id)?.find((event) => event.id === cursor);
        if (!recent && !await session.delivery?.findEvent?.(id, cursor)) {
          throw new AdapterError(`event ${cursor} is not a known cursor for job ${id}`, "not_found");
        }
        cursorSeq = eventSequence(cursor);
      }
      const remaining = () => Math.max(0, began + input.wait_ms - this.options.now());
      type Outcome = NonNullable<ProcessResult["wait"]>["outcome"];
      const snapshot = () => {
        const records = ids.map((id) => session.records.get(id)!);
        const events = ids.flatMap((id) => (session.journal.get(id) ?? []).filter((event) =>
          event.kind === "terminal" || eventSequence(event.id) > cursorSeq));
        const terminal = records.filter((record) => terminalState(record.state));
        const terminalIds = new Set(terminal.map((record) => record.id));
        const satisfiedIds = ids.filter((id) => terminalIds.has(id) ||
          (input.until === "event" && events.some((event) => event.jobId === id && (event.kind === "pattern" || event.critical))));
        const satisfied = input.mode === "all" ? satisfiedIds.length === ids.length : satisfiedIds.length > 0;
        const outcome: Outcome | undefined = !satisfied ? undefined :
          terminal.length ? "terminal" : events.some((event) => event.kind === "pattern") ? "pattern" : "diagnostic";
        const patternsMatched = Object.fromEntries(ids.filter((id) => session.policies.get(id)?.patterns)
          .map((id) => [id, session.matchedPatterns.get(id)?.size ?? 0]));
        return { records, events, terminal, satisfiedIds, patternsMatched, outcome };
      };

      const completion = await new Promise<Omit<ReturnType<typeof snapshot>, "outcome"> & { elapsedMs: number; outcome: Outcome }>((resolve) => {
        let timer: unknown;
        let coalesce: unknown;
        let done = false;
        const finish = (state: ReturnType<typeof snapshot>, outcome: Outcome) => {
          if (done) return;
          done = true;
          if (timer !== undefined) this.options.clearTimer(timer);
          if (coalesce !== undefined) this.options.clearTimer(coalesce);
          session.waiters.delete(check);
          call.signal?.removeEventListener("abort", check);
          resolve({ ...state, outcome, elapsedMs: Math.max(0, this.options.now() - began) });
        };
        const check = (edge?: unknown) => {
          const current = snapshot();
          if (session.disposed || call.signal?.aborted) return finish(current, "aborted");
          // Take the terminal/event snapshot at the deadline edge, not after log reads.
          if (edge === "deadline" || !remaining()) return finish(current, current.outcome ?? "timeout");
          if (current.outcome === "terminal") return finish(current, "terminal");
          if (!current.outcome) return;
          if (edge === "coalesced" || (edge === "initial" && operation === "wait")) return finish(current, current.outcome);
          // Give Ready followed by immediate process exit a small bounded grace.
          if (coalesce === undefined) coalesce = this.options.setTimer(() => check("coalesced"), Math.min(25, remaining()));
        };
        session.waiters.add(check);
        call.signal?.addEventListener("abort", check, { once: true });
        timer = this.options.setTimer(() => check("deadline"), remaining());
        check("initial");
      });
      const { records, events, terminal, satisfiedIds, patternsMatched, outcome, elapsedMs } = completion;
      const jobs = records.map((record) => this.toView(session, record, { historical: false, pending: record.pendingEvents }));
      const result: ProcessResult = {
        ok: true, operation, ...(operation === "start" ? { job: jobs[0] } : { jobs }),
        wait: { outcome, elapsedMs, satisfiedIds, patternsMatched,
          next: outcome === "timeout" || outcome === "aborted"
            ? jobs.filter(j => j.endedAt === null).map(j => {
              const wakes = j.wakeOn ?? [];
              return `${j.id} still running; ${!wakes.length || session.notifyModes.get(j.id) === "off" ? "automatic notifications off" : `configured wake_on=[${wakes.join(",")}]; no polling needed for those events`}`;
            }).join("; ") || "No live jobs in this wait."
            : terminal.length === ids.length ? "All listed jobs are terminal; full logs are at the paths above."
            : "Any live jobs continue running; use process_wait for terminal or for events after the last event ID." },
        held: await this.heldStatus(session),
      };
      const chosen = this.limitEvents(events, 32, input.until === "terminal" ? terminal.map((r) => r.id) : satisfiedIds);
      if (chosen.length < events.length) result.warnings = ["Event view is bounded; use process_inspect for each job's recent events."];
      this.addEvents(session, result, call, chosen);
      const previewJobs = input.tail_lines === undefined
        ? terminal.filter(r => failedState(r.state) && session.policies.get(r.id)?.previewFailure)
        : records;
      const lines = input.tail_lines ?? 5;
      const budget = Math.floor((input.tail_lines === undefined ? 4096 : MAX_PREVIEW_BYTES) / Math.max(1, previewJobs.length));
      if (lines && previewJobs.length && session.manager && !session.disposed) {
        const previews: Record<string, ProcessPreview> = {};
        for (const { id } of previewJobs) {
          try {
            const inspect = (stream: "stdout" | "stderr" | "both") => session.manager!.inspect(id, { tailLines: lines, stream, maxBytes: budget });
            const view = (rows: Awaited<ReturnType<typeof inspect>>, stream: "stdout" | "stderr" | "both") =>
              rows[0] && this.previewFromRecord(rows[0], lines, stream);
            if (input.tail_lines !== undefined) {
              const preview = view(await inspect("both"), "both");
              if (preview) previews[id] = preview;
            } else {
              const stderr = view(await inspect("stderr"), "stderr");
              if (stderr?.stderr.trim()) previews[id] = stderr;
            }
          } catch (error) { this.report(error); }
        }
        if (Object.keys(previews).length) result.previews = previews;
      }
      return this.decorate(result);
    } finally {
      for (const id of ids) {
        const left = (session.waitPins.get(id) ?? 1) - 1;
        if (left) session.waitPins.set(id, left);
        else session.waitPins.delete(id);
      }
      this.prune(session);
    }
  }

  private limitEvents(events: ProcessEvent[], cap: number, primaryIds: string[] = []): ProcessEvent[] {
    const best = new Set(events.slice().sort((a, b) => {
      const priority = (e: ProcessEvent) => e.kind === "terminal" ? 0 : primaryIds.includes(e.jobId) ? 1 : 2;
      return priority(a) - priority(b) || b.createdAt - a.createdAt || eventSequence(b.id) - eventSequence(a.id);
    }).slice(0, cap).map((event) => event.id));
    return events.filter((event) => best.has(event.id));
  }

  private addEvents(session: SessionRuntime, result: ProcessResult, call: ToolCallInfo | undefined, chosen: ProcessEvent[], evidenceRows: readonly Evidence[] = []) {
    if (!chosen.length) return;
    let branch: HostSnapshot | undefined;
    try { if (evidenceRows.length && !session.disposed) branch = this.snapshot(session); }
    catch (error) { this.report(error); }
    const byId = new Map(evidenceRows.map((e) => [e.eventId, e]));
    const jobs = new Map((result.job ? [result.job] : result.jobs ?? []).map((j) => [j.id, j]));
    for (const event of chosen) {
      const job = jobs.get(event.jobId);
      if (job && event.kind === "terminal") job.terminalEventId = event.id;
    }
    result.events = chosen.map((stored) => {
      // Historical event rows may contain output from a matched line.
      const event = stored.kind === "terminal" ? stored : { ...stored, text: "" };
      const evidence = byId.get(event.id);
      if (!evidence || !branch) return event;
      const receipt = branch.receipts.find((r) => r.entryId === evidence.inBranch?.entryId)
        ?? branch.receipts.find((r) => r.eventIds.includes(event.id) &&
          (r.via === "tool_result" || evidence.attempts.some((a) => a.batchId === r.batchId)));
      const entryId = receipt?.entryId ?? evidence.inBranch?.entryId ?? evidence.accepted?.entryId;
      return { ...event, evidence: { ...evidence,
        ...(receipt ? { inBranch: { entryId: receipt.entryId, via: receipt.via ?? "notification", at: evidence.inBranch?.at ?? this.options.now() } } : {}),
        inCurrentBranch: !!entryId && branch.branchEntryIds.has(entryId),
        postEntryAssistantCompleted: evidence.postEntryAssistantCompleted || receipt?.completed || undefined,
      } };
    });
    // The renderer always prints the mandatory fields for precisely this array.
    // Nested codemode calls have no outer process-tool transcript receipt.
    if (call && result.operation !== "stop" && !call.toolCallId.includes("/") && result.ok) {
      result.receiptSchema = 2;
      result.sessionId = session.sessionId;
      result.runtimeId = session.runtimeId;
      result.observedEventIds = result.events.map((event) => event.id);
    }
  }

  async inspect(input: InspectInput, call: ToolCallInfo): Promise<ProcessResult> {
    try {
      const session = this.requireSession(call.ctx);
      const normalized = validateInspectInput(input);
      const tailLines = normalized.tail_lines ?? 0;
      const stream = normalized.stream ?? "both";
      if (normalized.id === undefined) {
        const records = session.manager ? await session.manager.inspect() : [];
        return this.decorate({
          ok: true,
          operation: "inspect",
          held: await this.heldStatus(session),
          jobs: records.filter((record) => existsSync(session.jobDirs.get(record.id) ?? path.dirname(record.logs.stdout))).map((record) =>
            this.toView(session, record, {
              historical: false,
              pending: record.pendingEvents,
            }),
          ),
        });
      }
      const id = normalized.id;
      let record: JobRecord | undefined;
      if (session.manager) {
        const found = await session.manager.inspect(id, {
          tailLines,
          stream,
          maxBytes: MAX_PREVIEW_BYTES,
        });
        record = found.find((candidate) => candidate.id === id);
      }
      record ??= session.records.get(id);
      if (record && !existsSync(session.jobDirs.get(id) ?? path.dirname(record.logs.stdout))) record = undefined;
      if (record) {
        const archived = await session.delivery?.events?.(id).catch(() => []) ?? [];
        const evidence = session.delivery?.events ? archived.map((row) => row.evidence)
          : await session.delivery?.inspect(id).catch(() => undefined);
        const result: ProcessResult = {
          ok: true,
          operation: "inspect",
          job: this.toView(session, record, {
            historical: false,
            pending: evidence ? pendingCount(evidence) : record.pendingEvents,
          }),
        };
        const preview = this.previewFromRecord(record, tailLines, stream);
        if (preview) result.preview = preview;
        if (evidence) {
          result.notifications = summarizeEvidence(
            session.notifyModes.get(id) ?? "off",
            evidence,
          );
        }
        result.held = await this.heldStatus(session);
        const events = new Map(archived.map(({ event }) => [event.id, event]));
        for (const event of session.journal.get(id) ?? []) if (!events.has(event.id)) events.set(event.id, event);
        const ordered = [...events.values()].sort((a, b) => eventSequence(a.id) - eventSequence(b.id));
        this.addEvents(session, result, call, this.limitEvents(ordered, 32), evidence);
        if (ordered.length > 32) result.warnings = [`Showing 32 of ${ordered.length} recorded events.`];
        return this.decorate(result);
      }
      const historical = await this.findHistorical(session, id, tailLines, stream);
      if (historical) return this.decorate(historical);
      return this.failure(
        "inspect",
        new AdapterError(`job ${id} is not owned by this session/runtime; foreign and unknown ids are never adopted`, "not_found"),
      );
    } catch (error) {
      return this.failure("inspect", error);
    }
  }

  async unwatch(input: {ids:string[]}, call: ToolCallInfo): Promise<ProcessResult> {
    try {
      const session=this.requireSession(call.ctx);
      const {ids}=validateWaitInput({ids:input.ids});
      for(const id of ids) if(!session.records.has(id)) throw new AdapterError(`job ${id} is not owned by this runtime`,"not_owned");
      const delivery=this.ensureDelivery(session);
      for(const id of ids) {
        session.notifyModes.set(id,"off");
        const policy=session.policies.get(id); if(policy) policy.wake=[];
      }
      for(const id of ids) {await this.flushJobEvents(session,id); await delivery.intentionalStop(id,"unwatched");}
      return {ok:true,operation:"unwatch",jobs:ids.map(id=>this.toView(session,session.records.get(id)!,{historical:false,pending:0}))};
    } catch(error){return this.failure("unwatch",error);}
  }
  async stop(input: StopInput, call: ToolCallInfo): Promise<ProcessResult> {
    try {
      const session = this.requireSession(call.ctx);
      const { id } = validateStopInput(input);
      const record = session.records.get(id);
      const manager = session.manager;
      if (!record || !manager || (!existsSync(session.jobDirs.get(id) ?? path.dirname(record.logs.stdout)) &&
          terminalState(record.state) && ["complete", "not_needed"].includes(record.cleanup.status))) {
        return this.failure(
          "stop",
          new AdapterError(`job ${id} is not a controllable job of this runtime; historical and foreign records stay read-only`, "not_owned"),
          record
            ? this.toView(session, record, { historical: false, pending: record.pendingEvents })
            : undefined,
        );
      }
      const delivery = this.ensureDelivery(session);
      const notify = session.notifyModes.get(id) ?? "off";
      // Retire pending events (including pending patterns) before stopping, so
      // the stop response itself is the only terminal evidence and does not
      // wake the agent.
      session.stopping.add(id);
      await this.flushJobEvents(session, id);
      await delivery.intentionalStop(id);
      let stopped: JobRecord;
      try {
        stopped = await manager.stop(id);
      } catch (error) {
        await this.flushJobEvents(session, id);
        const evidence = await delivery.inspect(id).catch(() => [] as Evidence[]);
        await delivery.intentionalStop(id);
        return this.failure(
          "stop",
          error,
          this.toView(session, record, { historical: false, pending: pendingCount(evidence) }),
          summarizeEvidence(notify, evidence),
        );
      }
      session.records.set(id, stopped);
      await this.flushJobEvents(session, id);
      // The stop-generated terminal event is retired too: the outcome is
      // already in this tool response, so no automatic wake is requested.
      await delivery.intentionalStop(id);
      const evidence = await delivery.inspect(id).catch(() => [] as Evidence[]);
      const cleanupOk = stopped.cleanup.status === "complete" || stopped.cleanup.status === "not_needed";
      const terminal = terminalState(stopped.state);
      const result: ProcessResult = {
        ok: cleanupOk && terminal,
        operation: "stop",
        job: this.toView(session, stopped, {
          historical: false,
          pending: pendingCount(evidence),
        }),
        notifications: summarizeEvidence(notify, evidence),
      };
      result.held = await this.heldStatus(session);
      this.addEvents(session, result, call, (session.journal.get(id) ?? []).filter((e) => e.kind === "terminal"), evidence);
      if (!result.ok) {
        result.error = {
          code: terminal ? "cleanup_incomplete" : "not_terminal",
          message: terminal
            ? `stop finished with cleanup=${stopped.cleanup.status}; descendants may remain`
            : `job did not reach a terminal state (state=${stopped.state})`,
        };
      }
      return this.decorate(result);
    } catch (error) {
      return this.failure("stop", error);
    }
  }

  // ------------------------------------------------------- host lifecycle

  sessionStart(_event: unknown, ctx: ExtensionContext): void {
    try {
      const session = this.adopt(ctx);
      const config = this.getConfig();
      const sweep = () => {
        void retainJobs(path.join(this.options.stateRoot, "process-jobs"), config).then(({ warning }) => {
          if (warning && !session.disposed && ctx.hasUI) ctx.ui.notify(warning, "warning");
        }).catch((error) => { if (!session.disposed && ctx.hasUI) ctx.ui.notify(errorMessage(error), "warning"); });
      };
      if (!session.retentionTimer) { sweep(); session.retentionTimer = setInterval(sweep, 86400000); session.retentionTimer.unref(); }
    } catch (error) {
      this.report(error);
      if (ctx.hasUI) ctx.ui.notify(errorMessage(error), "error");
    }
  }

  async sessionShutdown(_event: unknown, ctx: ExtensionContext): Promise<void> {
    const session = this.session;
    if (!session) return;
    // Fence synchronously before the first await so no callback can use the
    // old context or start new work.
    this.session = undefined;
    await this.shutdownRuntime(session, ctx);
  }

  beforeAgentStart(event: unknown, ctx: ExtensionContext): void {
    try {
      const session = this.adopt(ctx);
      this.cancelCoalescing(session);
      session.outcome = undefined;
      session.spawnDepth = 0;
      const candidate = event as {
        messageType?: unknown;
        message?: { customType?: unknown; details?: unknown };
      };
      if (candidate?.messageType === "custom") {
        session.pendingHumanRelease = undefined;
        const details = candidate.message?.details;
        if (candidate.message?.customType === NOTIFICATION_CUSTOM_TYPE && isRecord(details)
          && typeof details.batchId === "string" && details.batchId === session.requestedBatchId) {
          session.ownRunActive = true;
          session.requestedBatchId = undefined;
          session.spawnDepth = typeof details.spawnDepth === "number" ? details.spawnDepth : 1;
        }
      } else if (candidate?.messageType === "user") {
        if (session.pendingHumanRelease) {
          // The human prompt was accepted and its run is starting: this is the
          // boundary at which a previous abort hold may be released.
          const source = session.pendingHumanRelease;
          session.pendingHumanRelease = undefined;
          session.delivery?.humanInput(source);
        }
      }
    } catch (error) {
      this.report(error);
    }
  }

  agentBeforeSettle(event: { outcome?: 'completed' | 'aborted' | 'error' }, ctx: ExtensionContext): void {
    try { this.adopt(ctx).outcome = event.outcome; } catch (error) { this.report(error); }
  }

  async agentSettled(event: { aborted?: boolean }, ctx: ExtensionContext): Promise<void> {
    try {
      const session = this.adopt(ctx);
      const own = session.ownRunActive || session.requestedBatchId !== undefined;
      const outcome = event.aborted ? "aborted" : session.outcome;
      this.cancelCoalescing(session);
      session.outcome = undefined;
      session.spawnDepth = 0;
      session.ownRunActive = false;
      session.requestedBatchId = undefined;
      const delivery = session.delivery;
      if (!delivery) return;
      delivery.settled({ aborted: outcome === "aborted", notificationInitiatedRun: own, ...(outcome ? { outcome } : {}) });
      // Events that arrived while the host was active must participate even if
      // their durable append was still in flight at the settle boundary.
      await Promise.all([...session.eventTails.values()]);
      await delivery.safeIdle("external-settle");
      await this.updateStatus(session);
    } catch (error) {
      this.report(error);
    }
  }

  input(event: { source?: string }, ctx: ExtensionContext): void {
    try {
      const session = this.adopt(ctx);
      const source = event?.source;
      // Every new input invalidates older provenance first. Only explicit
      // allowed sources may then arm a release; untrusted RPC and extension
      // input leave the hold armed with nothing pending.
      session.pendingHumanRelease = undefined;
      if (source === "interactive") {
        session.pendingHumanRelease = "interactive";
      } else if (source === "rpc" && this.options.trustRpc) {
        // RPC provenance is a host policy decision, not human authentication.
        session.pendingHumanRelease = "trusted-rpc";
      }
      // Input alone never releases: only a subsequent accepted run
      // (before_agent_start with messageType "user") applies the pending release.
    } catch (error) {
      this.report(error);
    }
  }

  async sessionTree(_event: unknown, ctx: ExtensionContext): Promise<void> {
    try {
      const session = this.adopt(ctx);
      this.refreshRetirement(session);
      if (session.delivery) await session.delivery.branchChanged();
    } catch (error) {
      this.report(error);
    }
  }

  async sessionCompact(_event: unknown, ctx: ExtensionContext): Promise<void> {
    try {
      this.scheduleIdleProbe(this.adopt(ctx));
    } catch (error) {
      this.report(error);
    }
  }

  async dispose(): Promise<void> {
    this.hostDisposed = true;
    const session = this.session;
    this.session = undefined;
    if (session) await this.shutdownRuntime(session);
  }

  // ------------------------------------------------------------ internals

  private adopt(ctx: ExtensionContext): SessionRuntime {
    this.assertLive();
    const canonical = canonicalToken(readSessionId(ctx), "s");
    if (this.session && this.session.sessionId !== canonical) {
      // Replacement without a shutdown hook: fence the old generation instead
      // of ever reusing it.
      const old = this.session;
      this.session = undefined;
      this.report(
        new AdapterError("session id changed without session_shutdown; retiring the previous runtime", "scope"),
      );
      void this.shutdownRuntime(old);
    }
    if (!this.session) {
      this.session = new SessionRuntime(
        canonical,
        canonicalToken(this.options.newRuntimeId(), "rt"),
        this.options.stateRoot,
      );
    }
    this.session.ctx = ctx;
    return this.session;
  }

  private requireSession(ctx: ExtensionContext): SessionRuntime {
    try {
      return this.adopt(ctx);
    } catch (error) {
      if (error instanceof AdapterError) throw error;
      throw new AdapterError("session context is not available", "disposed");
    }
  }

  private assertLive(): void {
    if (this.hostDisposed) {
      throw new AdapterError("process adapter is disposed", "disposed");
    }
  }

  private createPort(session: SessionRuntime): DeliveryPort {
    return {
      snapshot: () => this.snapshot(session),
      failurePreview: event => {
        if (!event.terminal || !["failed", "timed_out", "unknown"].includes(event.terminal.status) ||
            !session.policies.get(event.jobId)?.previewFailure) return "";
        const dir = session.jobDirs.get(event.jobId);
        if (!dir || event.stderrPath !== path.join(dir, "stderr.log")) return "";
        return readPreview(event.stderrPath, 5, 768).text;
      },
      send: (batch) => this.sendBatch(session, batch),
    };
  }

  private snapshot(session: SessionRuntime): HostSnapshot {
    if (session.disposed || !session.ctx) {
      throw new AdapterError("no live session context for a delivery snapshot", "disposed");
    }
    const ctx = session.ctx;
    const branch = ctx.sessionManager.getBranch();
    const branchEntryIds = new Set<string>();
    const receipts: TranscriptReceipt[] = [];
    const pending = new Map<string, TranscriptReceipt>();
    const indexById = new Map<string, number>();
    for (const [i, entry] of branch.entries()) {
      branchEntryIds.add(entry.id);
      indexById.set(entry.id, i);
      if (entry.type === "compaction") {
        const firstKept = indexById.get(entry.firstKeptEntryId);
        for (const [id, receipt] of pending) {
          if (firstKept === undefined || (indexById.get(id) ?? Infinity) < firstKept) {
            receipt.visible = false;
            pending.delete(id);
          }
        }
      }
      if (entry.type === "context_edit") {
        const receipt = pending.get(entry.targetId);
        if (receipt) { receipt.visible = false; pending.delete(entry.targetId); }
      }
      let receipt = receiptFromEntry(entry);
      if (entry.type === "message") {
        const message = entry.message;
        if (message.role === "assistant" && ["stop", "toolUse", "length"].includes(message.stopReason)) {
          for (const prior of pending.values()) prior.completed = true;
          pending.clear();
        }
        if (message.role === "toolResult" && !message.isError
          && ["process_start", "process_wait", "process_inspect", "codemode"].includes(message.toolName)
          && !message.toolCallId.includes("/")) {
          const details: unknown = message.toolName === "codemode"
            ? (isRecord(message.details) ? message.details.processReceipt : undefined) : message.details;
          const [modelText] = message.content;
          if (isRecord(details) && details.receiptSchema === 2 && details.sessionId === session.sessionId
            && details.runtimeId === session.runtimeId && Array.isArray(details.observedEventIds)
            && details.observedEventIds.length <= 32 && details.observedEventIds.every((id) => typeof id === "string")
            // Refuse edited/truncated tool text even if an observer left the details intact.
            && message.content.length === 1 && modelText?.type === "text" && details.receiptTextSha256 === receiptTextHash(modelText.text)) {
            receipt = { entryId: entry.id, batchId: "direct", eventIds: details.observedEventIds, via: "tool_result" };
          }
        }
      }
      if (receipt) {
        receipt.visible = true;
        pending.set(entry.id, receipt);
        receipts.push(receipt);
      }
    }
    return {
      sessionId: session.sessionId,
      runtimeId: session.runtimeId,
      idle: ctx.isIdle() === true,
      pendingMessages: ctx.hasPendingMessages() === true,
      branchEntryIds,
      receipts,
    };
  }

  /** Synchronous: delivery calls this only after its final fence recheck. */
  private sendBatch(session: SessionRuntime, batch: DeliveryBatch): void {
    if (session.disposed || !session.ctx) {
      throw new AdapterError("delivery runtime is disposed", "disposed");
    }
    if (batch.triggerTurn) session.requestedBatchId = batch.id;
    try {
      this.options.pi.sendMessage(
        {
          customType: NOTIFICATION_CUSTOM_TYPE,
          content: batch.content,
          display: true,
          details: {
            schema: 1,
            batchId: batch.id,
            eventIds: [...batch.eventIds],
            sessionId: session.sessionId,
            runtimeId: session.runtimeId,
            triggerTurn: batch.triggerTurn,
            spawnDepth: batch.spawnDepth,
          },
        },
        { triggerTurn: batch.triggerTurn, deliverAs: "followUp" },
      );
    } catch (error) {
      session.requestedBatchId = undefined;
      throw error;
    }
  }

  private ensureDelivery(session: SessionRuntime): DeliveryModule {
    if (session.delivery) return session.delivery;
    if (session.disposed) throw new AdapterError("runtime is disposed", "disposed");
    const directory = resolveRuntimeOutboxDir({
      stateRoot: this.options.stateRoot,
      sessionId: session.sessionId,
      runtimeId: session.runtimeId,
    });
    session.delivery = this.options.createDelivery({
      port: this.createPort(session),
      store: this.options.createOutbox(directory),
      sessionId: session.sessionId,
      runtimeId: session.runtimeId,
      trustRpc: this.options.trustRpc,
      now: this.options.now,
      setTimer: this.options.setTimer,
      clearTimer: this.options.clearTimer,
      onError: (error) => {
        this.report(error);
        if (["budget", "oversize", "persistence"].includes(errorCode(error))) this.warnDelivery(session, error);
      },
    });
    return session.delivery;
  }

  private async ensureManager(session: SessionRuntime): Promise<ProcessManager> {
    if (session.manager) {
      if (session.disposed) throw new AdapterError("runtime is disposed", "disposed");
      return session.manager;
    }
    if (session.managerLoading) return session.managerLoading;
    const loading = (async () => {
      const factory = await this.options.loadManager();
      if (typeof factory !== "function") {
        throw new AdapterError("process runtime module is not usable", "runtime_unavailable");
      }
      if (session.disposed) {
        throw new AdapterError("runtime was disposed during initialization", "disposed");
      }
      const manager = factory({
        sessionId: session.sessionId,
        runtimeId: session.runtimeId,
        runtimeDir: session.runtimeDir,
        maxRunning: this.getConfig().maxRunning,
        verifyLaunch: () => this.requireBuiltinBash(session),
        storagePressure: () => storagePressure(path.join(this.options.stateRoot, "process-jobs"), this.getConfig()),
        onStorageChange: (record, reason) => {
          if (session.disposed) return;
          session.records.set(record.id, record);
          const content = reason
            ? `Job ${record.id}: log writing paused (${reason}). Process and pattern monitoring continue. New stdout/stderr bytes are discarded, not buffered. Free disk space or reduce process archive usage; writing resumes automatically when space is available. Lost bytes cannot be recovered.`
            : `Job ${record.id}: log writing resumed. Earlier output was lost; logs remain incomplete.`;
          // Visible to the user and in the next model context, never a new turn.
          try {
            this.options.pi.sendMessage({ customType: "pi-processes-storage", content, display: true },
              { triggerTurn: false, deliverAs: "followUp" });
          } catch (error) {
            this.warn(session, content);
            this.report(error);
          }
        },
      });
      if (session.disposed) {
        void Promise.resolve(manager.shutdown()).catch((error) => this.report(error));
        throw new AdapterError("runtime was disposed during initialization", "disposed");
      }
      session.manager = manager;
      return manager;
    })();
    session.managerLoading = loading;
    try {
      return await loading;
    } catch (error) {
      if (session.managerLoading === loading) session.managerLoading = undefined;
      throw error;
    }
  }

  /** Outer assistant tool-call entry; nested calls collapse to their root. */
  private resolveOwner(session: SessionRuntime, call: ToolCallInfo): DeliveryOwner {
    const rootToolCallId = call.toolCallId.split("/")[0] ?? call.toolCallId;
    if (rootToolCallId.length === 0) {
      throw new AdapterError("tool call has no stable root id", "owner_unresolved");
    }
    let branch;
    try {
      branch = call.ctx.sessionManager.getBranch();
    } catch (error) {
      throw new AdapterError(`cannot read the active branch: ${errorMessage(error)}`, "owner_unresolved");
    }
    for (let index = branch.length - 1; index >= 0; index -= 1) {
      const entry = branch[index];
      if (entry.type !== "message") continue;
      const message = entry.message as unknown as {
        role?: string;
        content?: unknown;
      };
      if (message.role !== "assistant" || !Array.isArray(message.content)) continue;
      const hasCall = message.content.some(
        (part) => isRecord(part) && part.type === "toolCall" && part.id === rootToolCallId,
      );
      if (!hasCall) continue;
      if (!SAFE_TOKEN.test(entry.id)) {
        throw new AdapterError("launch ancestry entry id is not delivery-safe; nothing was launched", "owner_unresolved");
      }
      return {
        sessionId: session.sessionId,
        runtimeId: session.runtimeId,
        anchorEntryId: entry.id,
        rootToolCallId: canonicalToken(rootToolCallId, "tc"),
        spawnDepth: session.spawnDepth,
        spawnEpoch: session.delivery?.causalEpoch?.() ?? 0,
      };
    }
    throw new AdapterError("the assistant tool-call entry for this call is not on the active branch; nothing was launched", "owner_unresolved");
  }

  /** Mark every owned job whose launch anchor left the active branch. */
  private refreshRetirement(session: SessionRuntime): void {
    if (session.owners.size === 0 || !session.ctx) return;
    let branch;
    try {
      branch = session.ctx.sessionManager.getBranch();
    } catch {
      return;
    }
    const entryIds = new Set<string>();
    for (const entry of branch) entryIds.add(entry.id);
    for (const [jobId, owner] of session.owners) {
      if (!entryIds.has(owner.anchorEntryId)) session.retiredJobs.add(jobId);
    }
  }

  private handleJobEvent(session: SessionRuntime, event: JobEvent): void {
    if (session.disposed) return;
    const owner = session.owners.get(event.jobId);
    if (!owner) {
      this.report(new AdapterError(`event for an unowned job ${event.jobId}`, "scope"));
      return;
    }
    // Delivery retirement is irreversible and independent of pending rows:
    // once the launch ancestry leaves the active branch, later events from
    // that job are never recorded for automatic delivery again.
    this.refreshRetirement(session);
    let processEvent: ProcessEvent;
    try {
      const policy = session.policies.get(event.jobId);
      const wake = policy?.wake ?? [];
      const critical = event.code === "metadata_write_failed" || event.code === "capture_incomplete" ||
        ((event.stream === "stdout" || event.stream === "stderr") && event.record.capture.status === "incomplete");
      const enabled = event.kind === "pattern" ? wake.includes("pattern") : event.kind === "diagnostic"
        ? critical && (wake.includes("exit") || wake.includes("failure"))
        : event.record.cause !== "stop" && (wake.includes("exit") || (wake.includes("failure") && failedState(event.record.state)));
      const notify = enabled && !session.stopping.has(event.jobId) ? session.notifyModes.get(event.jobId) ?? "off" : "off";
      processEvent = toProcessEvent(event, owner, notify, policy?.repeat === true);
      if (event.kind === "diagnostic" && critical) processEvent.critical = true;
      if (event.kind === "terminal") session.records.set(event.jobId, event.record);
      if (processEvent.pattern !== undefined) {
        const matched = session.matchedPatterns.get(event.jobId) ?? new Set<string>();
        matched.add(processEvent.pattern);
        session.matchedPatterns.set(event.jobId, matched);
      }
      const events = session.journal.get(event.jobId) ?? [];
      events.push(processEvent);
      if (events.length > 64) {
        const index = events.findIndex((item) => item.coalesceKey !== undefined);
        events.splice(index < 0 ? 0 : index, 1);
      }
      session.journal.set(event.jobId, events);
      for (const check of session.waiters) check();
      if (session.retiredJobs.has(event.jobId)) return;
    } catch (error) {
      session.deliveryFailed.add(event.jobId);
      this.report(error);
      return;
    }
    let delivery: DeliveryModule;
    try {
      delivery = this.ensureDelivery(session);
    } catch (error) {
      session.deliveryFailed.add(event.jobId);
      this.report(error);
      return;
    }
    const previous = session.eventTails.get(event.jobId) ?? Promise.resolve();
    const next = previous
      .then(() => delivery.record(processEvent))
      .catch((error) => {
        // A failed/uncertain durable write must never authorize retention.
        session.deliveryFailed.add(event.jobId);
        this.report(error);
        this.warnDelivery(session, error);
      });
    session.eventTails.set(event.jobId, next);
    void next.then(() => {
      if (session.eventTails.get(event.jobId) === next) session.eventTails.delete(event.jobId);
      if (processEvent.notify !== "off") this.dispatchIfIdle(session);
      void this.updateStatus(session);
    });
  }

  private async flushJobEvents(session: SessionRuntime, jobId: string): Promise<void> {
    const tail = session.eventTails.get(jobId);
    if (tail) await tail;
  }

  /**
   * A background event arriving while the host is genuinely idle is its own
   * external boundary. While busy (including a tool call) nothing is sent.
   */
  private dispatchIfIdle(session: SessionRuntime): void {
    if (session.disposed || !session.ctx || !session.delivery) return;
    let idle: boolean;
    let pending: boolean;
    try {
      idle = session.ctx.isIdle() === true;
      pending = session.ctx.hasPendingMessages() === true;
    } catch (error) {
      this.report(error);
      return;
    }
    if (!idle || pending || session.coalesceTimer) return;
    const handle = this.options.setTimer(() => {
      session.coalesceTimer = undefined;
      if (session.disposed) return;
      void session.delivery?.safeIdle("external-event").then(() => this.updateStatus(session)).catch((error) => this.report(error));
    }, 200);
    unrefTimer(handle);
    session.coalesceTimer = { handle };
  }

  private cancelCoalescing(session: SessionRuntime): void {
    if (!session.coalesceTimer) return;
    const { handle } = session.coalesceTimer;
    session.coalesceTimer = undefined;
    this.options.clearTimer(handle);
  }

  private scheduleIdleProbe(session: SessionRuntime): void {
    if (session.disposed || !session.delivery || session.probes.size > 0) return;
    let attempts = 0;
    const tick = () => {
      session.probes.clear();
      if (session.disposed) return;
      let idle = false;
      try {
        idle = session.ctx ? session.ctx.isIdle() === true : false;
      } catch (error) {
        this.report(error);
        return;
      }
      if (idle) {
        void session.delivery?.safeIdle("operation-finished").catch((error) => this.report(error));
        return;
      }
      attempts += 1;
      if (attempts >= this.options.compactProbe.attempts) return;
      const handle = this.options.setTimer(tick, this.options.compactProbe.intervalMs);
      unrefTimer(handle);
      session.probes.add(handle);
    };
    const handle = this.options.setTimer(tick, this.options.compactProbe.intervalMs);
    unrefTimer(handle);
    session.probes.add(handle);
  }

  private async shutdownRuntime(
    session: SessionRuntime,
    _ctx?: ExtensionContext,
  ): Promise<void> {
    if (session.disposed && session.delivery === undefined && session.manager === undefined) {
      return;
    }
    session.disposed = true;
    for (const check of session.waiters) check();
    this.cancelCoalescing(session);
    try { _ctx?.ui?.setStatus?.("pi-processes", undefined); } catch { /* stale UI */ }
    if (session.retentionTimer) clearInterval(session.retentionTimer);
    session.ctx = undefined;
    session.ownRunActive = false;
    session.requestedBatchId = undefined;
    for (const handle of session.probes) {
      try {
        this.options.clearTimer(handle);
      } catch {
        // The probe rechecks disposal when it fires.
      }
    }
    session.probes.clear();
    const jobs: Array<Promise<unknown>> = [];
    const manager = session.manager;
    if (session.delivery) {
      jobs.push(session.delivery.dispose());
      session.delivery = undefined;
    }
    if (session.manager) {
      jobs.push(session.manager.shutdown());
      session.manager = undefined;
    }
    if (jobs.length === 0) return;
    const settled = await sleepRace(
      Promise.allSettled(jobs),
      this.options.shutdownTimeoutMs,
      this.options.setTimer,
      this.options.clearTimer,
    );
    if (settled === TIMED_OUT) {
      this.report(
        new AdapterError(`shutdown did not finish within ${this.options.shutdownTimeoutMs}ms; current-runtime jobs may need manual cleanup`, "shutdown_timeout"),
      );
      return;
    }
    for (const item of settled) {
      if (item.status === "rejected") this.report(item.reason);
    }
    // shutdown suppresses runtime callbacks; establish the same terminal fence here.
    if (manager) for (const record of await manager.inspect()) {
      await this.flushJobEvents(session, record.id);
      if (session.deliveryFailed.has(record.id) || !existsSync(path.dirname(record.logs.stdout)) || !["complete", "not_needed"].includes(record.cleanup.status) || !terminalState(record.state) || record.state === "unknown") continue;
      await atomicWritePrivateFile(path.join(path.dirname(record.logs.stdout), "settled.json"), JSON.stringify({ id: record.id })).catch((error) => this.report(error));
    }
  }

  private toView(
    session: SessionRuntime,
    record: JobRecord,
    options: { historical: boolean; pending: number; jobDir?: string },
  ): JobView {
    const stdoutPath = path.isAbsolute(record.logs.stdout)
      ? record.logs.stdout
      : path.join(session.runtimeDir, record.id, "stdout.log");
    const stderrPath = path.isAbsolute(record.logs.stderr)
      ? record.logs.stderr
      : path.join(session.runtimeDir, record.id, "stderr.log");
    const jobDir =
      options.jobDir ??
      session.jobDirs.get(record.id) ??
      (path.isAbsolute(record.logs.stdout) ? path.dirname(record.logs.stdout) : session.runtimeDir);
    const control = options.historical
      ? { available: false, reason: "historical runtime record: metadata is read-only" }
      : {
          available: record.control.available === true,
          ...(record.control.reason === undefined ? {} : { reason: record.control.reason }),
        };
    return {
      id: record.id,
      runtimeId: record.runtimeId,
      // Display bound only: the full command stays in the runtime metadata.
      command: truncateUtf8(
        sanitizeInline(typeof record.command === "string" ? record.command : ""),
        512,
        "…[command truncated]",
      ),
      cwd: truncateUtf8(
        sanitizeInline(typeof record.cwd === "string" ? record.cwd : ""),
        2048,
        "…[cwd truncated]",
      ),
      label:
        typeof record.label === "string"
          ? truncateUtf8(sanitizeInline(record.label), 160, "…[label truncated]")
          : null,
      state: record.state,
      exitCode: Number.isInteger(record.exitCode) ? (record.exitCode as number) : null,
      signal: typeof record.signal === "string" ? record.signal : null,
      cause: record.cause ?? null,
      startedAt: Number.isFinite(record.startedAt) ? record.startedAt : 0,
      endedAt: Number.isFinite(record.endedAt) ? (record.endedAt as number) : null,
      deadlineAt: Number.isFinite(record.deadlineAt) ? (record.deadlineAt as number) : null,
      pid: Number.isInteger(record.pid) ? (record.pid as number) : null,
      pgid: Number.isInteger(record.pgid) ? (record.pgid as number) : null,
      stdoutPath,
      stderrPath,
      jobDir,
      ...(record.capture?.paused && record.endedAt === null ? { logPause: record.capture.paused } : {}),
      logBytesLost: (record.capture?.discarded?.stdout ?? 0) + (record.capture?.discarded?.stderr ?? 0),
      captureStatus: record.capture?.status ?? "unknown",
      captureBytes: {
        stdout: Number.isFinite(record.capture?.bytes?.stdout) ? record.capture.bytes.stdout : 0,
        stderr: Number.isFinite(record.capture?.bytes?.stderr) ? record.capture.bytes.stderr : 0,
      },
      captureDiagnostics: Array.isArray(record.capture?.diagnostics)
        ? record.capture.diagnostics.slice(0, 10).map((item) => ({
            stream:
              typeof item.stream === "string"
                ? truncateUtf8(sanitizeInline(item.stream), 32, "…")
                : "unknown",
            code:
              typeof item.code === "string"
                ? truncateUtf8(sanitizeInline(item.code), 64, "…")
                : "unknown",
            atOffset: Number.isFinite(item.atOffset) ? item.atOffset : 0,
            at: Number.isFinite(item.at) ? item.at : 0,
          }))
        : [],
      cleanupStatus: record.cleanup?.status ?? "unknown",
      controlAvailable: control.available === true,
      controlReason: control.reason ?? null,
      pendingEvents: Math.max(0, Math.trunc(options.pending)),
      historical: options.historical,
      wakeOn: options.historical ? undefined : session.policies.get(record.id)?.wake,
    };
  }

  private previewFromRecord(
    record: JobRecord & { preview?: { stdout?: string; stderr?: string; truncated?: boolean } },
    tailLines: number,
    stream: "stdout" | "stderr" | "both",
  ): ProcessPreview | undefined {
    if (tailLines <= 0 || !record.preview) return undefined;
    const pick = (name: "stdout" | "stderr") =>
      stream === "both" || stream === name ? sanitizePreview(record.preview?.[name] ?? "") : "";
    return combinePreview(
      pick("stdout"),
      pick("stderr"),
      record.preview.truncated === true,
    );
  }

  private async findHistorical(
    session: SessionRuntime,
    id: string,
    tailLines: number,
    stream: "stdout" | "stderr" | "both",
  ): Promise<ProcessResult | undefined> {
    const sessionRoot = path.join(this.options.stateRoot, "process-jobs", session.sessionId);
    let indexed: string | undefined;
    try { indexed = JSON.parse(await readFile(path.join(sessionRoot, "index", `${id}.json`), "utf8")).runtimeId; } catch {}
    for (const runtime of new Set([session.runtimeId, ...(indexed && SAFE_TOKEN.test(indexed) ? [indexed] : [])])) {
      const jobDir = path.join(sessionRoot, runtime, id);
      const record = await readHistoricalRecord(jobDir, id, session.sessionId);
      if (!record) continue;
      const preview = tailLines > 0 ? await readHistoricalPreview(jobDir, tailLines, stream) : undefined;
      const result: ProcessResult = { ok: true, operation: "inspect", job: this.toView(session, record, { historical: true, pending: 0, jobDir }), ...(preview ? { preview } : {}) };
      await this.addHistoricalEvents(session, result, jobDir, id);
      return result;
    }
    if (indexed) return undefined;
    let entries;
    try {
      entries = await readdir(sessionRoot, { withFileTypes: true });
    } catch {
      return undefined;
    }
    const candidates = entries
      .filter((entry) => entry.isDirectory())
      .map((entry) => entry.name)
      .filter(
        (name) => SAFE_TOKEN.test(name) && name !== session.runtimeId && name !== "delivery",
      )
      .sort();
    for (const runtimeDirName of candidates) {
      const jobDir = path.join(sessionRoot, runtimeDirName, id);
      const record = await readHistoricalRecord(jobDir, id, session.sessionId);
      if (!record) continue;
      const result: ProcessResult = {
        ok: true,
        operation: "inspect",
        job: this.toView(session, record, { historical: true, pending: 0, jobDir }),
      };
      if (tailLines > 0) {
        const preview = await readHistoricalPreview(jobDir, tailLines, stream);
        if (preview) result.preview = preview;
      }
      await this.addHistoricalEvents(session, result, jobDir, id);
      return result;
    }
    return undefined;
  }

  private async addHistoricalEvents(session: SessionRuntime, result: ProcessResult, jobDir: string, id: string) {
    const store = new FileOutboxStore(path.join(path.dirname(jobDir), "delivery"));
    try {
      const rows = await store.listJob(id, 32);
      this.addEvents(session, result, undefined, rows.map(({ event }) => event), rows.map(({ evidence }) => evidence));
    } catch (error) { this.report(error); }
  }

  private async heldStatus(session: SessionRuntime) {
    try { return await session.delivery?.held?.(); }
    catch (error) { this.report(error); return undefined; }
  }

  private warnDelivery(session: SessionRuntime, error: unknown): void {
    const key = errorCode(error);
    if (session.disposed || !session.ctx?.hasUI || session.deliveryWarnings.has(key)) return;
    session.deliveryWarnings.add(key);
    try { session.ctx.ui.notify(errorMessage(error), "warning"); } catch (failure) { this.report(failure); }
  }

  private warn(session: SessionRuntime, message: string): void {
    if (session.disposed || !session.ctx?.hasUI || session.warned === message) return;
    session.warned = message;
    try { session.ctx.ui.notify(message, "warning"); } catch (error) { this.report(error); }
  }

  private async updateStatus(session: SessionRuntime): Promise<void> {
    try {
      if (session.disposed || !session.ctx?.hasUI) return;
      const held = await this.heldStatus(session);
      if (session.disposed || !session.ctx?.hasUI) return;
      const live = [...session.records.values()].filter((r) => !terminalState(r.state)).length;
      const parts = [live ? `${live} running` : "", held ? `${held.count} held (${held.reason})` : ""].filter(Boolean);
      const status = parts.length ? `bg: ${parts.join(" · ")}` : undefined;
      if (status !== session.lastStatus) {
        session.lastStatus = status;
        session.ctx.ui.setStatus?.("pi-processes", status);
      }
      if (held) this.warn(session, held.reason);
      else session.warned = undefined;
    } catch (error) { this.report(error); }
  }

  private decorate(result: ProcessResult): ProcessResult {
    if (this.warnings.length === 0) return result;
    return { ...result, warnings: [...(result.warnings ?? []), ...this.warnings.slice(-5)] };
  }

  private failure(
    operation: ProcessResult["operation"],
    error: unknown,
    job?: JobView,
    notifications?: ProcessNotifications,
  ): ProcessResult {
    const result: ProcessResult = {
      ok: false,
      operation,
      error: { code: errorCode(error), message: errorMessage(error) },
    };
    if (job) result.job = job;
    if (notifications) result.notifications = notifications;
    return this.decorate(result);
  }

  private report(error: unknown): void {
    const message = truncateUtf8(
      sanitizeInline(error instanceof Error ? `${error.name}: ${error.message}` : String(error)),
      300,
      "…",
    );
    if (message) {
      this.warnings.push(message);
      if (this.warnings.length > MAX_WARNINGS) this.warnings.splice(0, this.warnings.length - MAX_WARNINGS);
    }
    try {
      this.options.onError(error);
    } catch {
      // A diagnostics hook must never take the adapter down.
    }
  }
}

// ---------------------------------------------------------- event mapping

export function toProcessEvent(
  event: JobEvent,
  owner: DeliveryOwner,
  notify: NotifyMode,
  repeat = false,
): ProcessEvent {
  const record = event.record;
  const stdoutPath = record.logs?.stdout;
  const stderrPath = record.logs?.stderr;
  if (typeof stdoutPath !== "string" || !path.isAbsolute(stdoutPath)) {
    throw new AdapterError("job stdout log path is missing or not absolute", "internal");
  }
  if (typeof stderrPath !== "string" || !path.isAbsolute(stderrPath)) {
    throw new AdapterError("job stderr log path is missing or not absolute", "internal");
  }
  const base: ProcessEvent = {
    schema: 1,
    id: event.id,
    jobId: canonicalToken(event.jobId, "job"),
    owner,
    createdAt: Number.isFinite(event.at) ? event.at : Date.now(),
    kind: event.kind,
    notify,
    stdoutPath,
    stderrPath,
    text: "",
  };
  if (event.kind === "terminal") {
    base.terminal = {
      status: record.state,
      exitCode: Number.isInteger(record.exitCode) ? (record.exitCode as number) : null,
      signal: typeof record.signal === "string" ? record.signal : null,
      reason: record.cause ?? (record.state === "timed_out" ? "timeout" : "natural"),
    };
    base.text = `cleanup=${record.cleanup?.status ?? "unknown"} capture=${record.capture?.status ?? "unknown"}`;
  } else if (event.kind === "pattern") {
    const pattern = truncateUtf8(event.pattern ?? "", 256, "…");
    base.pattern = pattern;
    base.stream = event.stream ?? "stdout";
    if (repeat) base.coalesceKey = `${base.stream}:${pattern}`;
  } else {
    const code = truncateUtf8(
      event.code ?? record.capture?.diagnostics?.[0]?.code ?? "capture",
      128,
      "…",
    );
    base.code = sanitizeInline(code);
    base.stream = event.stream;
  }
  if (
    typeof event.suppressedCount === "number" &&
    Number.isInteger(event.suppressedCount) &&
    event.suppressedCount >= 0
  ) {
    base.suppressedCount = event.suppressedCount;
  }
  return base;
}

// ---------------------------------------------------- historical metadata

async function readHistoricalRecord(
  jobDir: string,
  id: string,
  sessionId: string,
): Promise<JobRecord | undefined> {
  for (const fileName of HISTORICAL_METADATA_FILES) {
    const file = path.join(jobDir, fileName);
    let text: string;
    try {
      text = await readFile(file, "utf8");
    } catch {
      continue;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch {
      continue;
    }
    const container = isRecord(parsed) && isRecord(parsed.record) ? parsed.record : parsed;
    if (!isRecord(container)) continue;
    if (container.id !== id) continue;
    const parsedSession = container.sessionId;
    if (parsedSession !== undefined && parsedSession !== sessionId) continue;
    return coerceHistoricalRecord(container, id, jobDir, sessionId);
  }
  return undefined;
}

function coerceHistoricalRecord(
  value: Record<string, unknown>,
  id: string,
  jobDir: string,
  sessionId: string,
): JobRecord {
  const logs = isRecord(value.logs) ? value.logs : {};
  const metaPath = (candidate: unknown, fallback: string): string =>
    typeof candidate === "string" &&
    path.isAbsolute(candidate) &&
    !CONTROL_CHARS.test(candidate)
      ? candidate
      : fallback;
  const stdout = metaPath(logs.stdout, path.join(jobDir, "stdout.log"));
  const stderr = metaPath(logs.stderr, path.join(jobDir, "stderr.log"));
  const rawState = typeof value.state === "string" ? value.state : "unknown";
  const state: ExecutionState =
    rawState === "starting" || rawState === "running"
      ? // A reload cannot prove a persisted live process is still ours.
        "unknown"
      : rawState === "succeeded" ||
          rawState === "failed" ||
          rawState === "stopped" ||
          rawState === "timed_out" ||
          rawState === "unknown"
        ? rawState
        : "unknown";
  const capture = isRecord(value.capture) ? value.capture : {};
  const captureBytes = isRecord(capture.bytes) ? capture.bytes : {};
  const cleanup = isRecord(value.cleanup) ? value.cleanup : {};
  const cleanupStatus = cleanup.status;
  return {
    id,
    runtimeId:
      typeof value.runtimeId === "string"
        ? truncateUtf8(sanitizeInline(value.runtimeId), 128, "…")
        : path.basename(path.dirname(jobDir)),
    sessionId,
    command: typeof value.command === "string" ? value.command : "",
    cwd: typeof value.cwd === "string" ? value.cwd : "",
    ...(typeof value.label === "string" ? { label: value.label } : {}),
    acceptedAt: numberOr(value.acceptedAt, 0),
    startedAt: numberOr(value.startedAt, 0),
    endedAt: value.endedAt === null ? null : numberOr(value.endedAt, 0),
    deadlineAt: Number.isFinite(value.deadlineAt) ? (value.deadlineAt as number) : null,
    state,
    exitCode: Number.isInteger(value.exitCode) ? (value.exitCode as number) : null,
    signal: typeof value.signal === "string" ? value.signal : null,
    cause:
      value.cause === "natural" ||
      value.cause === "stop" ||
      value.cause === "timeout" ||
      value.cause === "signal"
        ? value.cause
        : null,
    pid: Number.isInteger(value.pid) ? (value.pid as number) : null,
    pgid: Number.isInteger(value.pgid) ? (value.pgid as number) : null,
    logs: { stdout, stderr },
    capture: {
      transport: "pipe",
      status:
        capture.status === "complete" || capture.status === "incomplete"
          ? capture.status
          : "unknown",
      bytes: {
        stdout: numberOr(captureBytes.stdout, 0),
        stderr: numberOr(captureBytes.stderr, 0),
      },
      discarded: {
        stdout: numberOr(isRecord(capture.discarded) ? capture.discarded.stdout : 0, 0),
        stderr: numberOr(isRecord(capture.discarded) ? capture.discarded.stderr : 0, 0),
      },
      diagnostics: Array.isArray(capture.diagnostics)
        ? capture.diagnostics.slice(0, 10).filter(isRecord).map((item) => ({
            stream: typeof item.stream === "string" ? item.stream : "unknown",
            code: typeof item.code === "string" ? item.code : "unknown",
            atOffset: numberOr(item.atOffset, 0),
            at: numberOr(item.at, 0),
          }))
        : [],
    },
    cleanup: { status: cleanupStatusOf(cleanupStatus) },
    crashCleanup: value.crashCleanup === "armed" ? "armed" : "unavailable",
    control: { available: false, reason: "historical runtime record" },
    pendingEvents: 0,
  };
}

function numberOr(value: unknown, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) ? value : fallback;
}

function cleanupStatusOf(value: unknown): CleanupStatus {
  return value === "complete" || value === "incomplete" || value === "unknown" || value === "not_needed"
    ? value
    : "unknown";
}

async function readFileTail(file: string, maxBytes: number): Promise<string | undefined> {
  let info;
  try {
    info = await stat(file);
  } catch {
    return undefined;
  }
  if (!info.isFile()) return undefined;
  const length = Math.min(info.size, Math.max(1, Math.min(maxBytes, HISTORICAL_TAIL_BYTES)));
  const start = Math.max(0, info.size - length);
  const handle = await open(file, "r");
  try {
    const buffer = Buffer.alloc(length);
    const { bytesRead } = await handle.read(buffer, 0, length, start);
    return buffer.subarray(0, bytesRead).toString("utf8");
  } finally {
    await handle.close();
  }
}

function tailLinesFrom(text: string, tailLines: number): string {
  const lines = text.split(/\r?\n/);
  if (lines.length > 0 && lines[lines.length - 1] === "") lines.pop();
  return lines.slice(-tailLines).join("\n");
}

async function readHistoricalPreview(
  jobDir: string,
  tailLines: number,
  stream: "stdout" | "stderr" | "both",
): Promise<ProcessPreview | undefined> {
  const pick = async (name: "stdout" | "stderr"): Promise<string | undefined> => {
    if (stream !== "both" && stream !== name) return "";
    const text = await readFileTail(path.join(jobDir, `${name}.log`), MAX_PREVIEW_BYTES * 2);
    if (text === undefined) return undefined;
    return sanitizePreview(tailLinesFrom(text, tailLines));
  };
  const stdout = await pick("stdout");
  const stderr = await pick("stderr");
  if (stdout === undefined && stderr === undefined) return undefined;
  return combinePreview(stdout ?? "", stderr ?? "", false);
}

// ------------------------------------------------------------------ factory

/**
 * Create the host adapter. Construction performs no I/O and starts no timers;
 * the manager and delivery module are created on first actual use.
 */
export function createProcessHost(options: ProcessHostOptions): ProcessHost {
  return new ProcessHostImpl(options);
}
