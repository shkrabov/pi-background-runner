/**
 * Bounded durable delivery for process events (Pi Processes Local v1).
 *
 * Runtime-independent delivery policy:
 * - durable outbox rows first, host transport second;
 * - transcript acceptance is evidence, never proof of model action;
 * - idle-only custom messages, never steering and never a host queue;
 * - abort/hold, owner ancestry and irreversible branch retirement fences;
 * - 64 pending wake rows, <=8 KiB terminal-priority batches, repeat cooldown;
 * - subsequent wake batches only at a verified normal boundary with
 *   transcript progress from the preceding notification.
 *
 * This module does not own processes, PIDs, logs, prompts or context. It never
 * edits system prompts, injects context reminders or retries a provider error.
 * The adapter supplies entry IDs, ancestry, receipts and run provenance.
 */
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import type {
  DeliveryBatch,
  DeliveryModule,
  DeliveryPort,
  EntryId,
  EventId,
  Evidence,
  HostSnapshot,
  JobId,
  OutboxStore,
  ProcessEvent,
  TranscriptReceipt,
} from './delivery-contract.ts';

/** Defaults are the SPEC bounds; tests override cooldown/limits. */
export const DEFAULT_MAX_PENDING_EVENTS = 64;
export const DEFAULT_MAX_BATCH_BYTES = 8192;
export const DEFAULT_OUTPUT_COOLDOWN_MS = 10_000;
export const DEFAULT_MAX_ATTEMPTS = 3;
export const NOTIFICATION_CUSTOM_TYPE = 'pi-processes-notify';

/** An explicit, bounded delivery failure. Never a silent drop. */
export type DeliveryErrorCode =
  | 'validation'
  | 'scope'
  | 'oversize'
  | 'budget'
  | 'disposed'
  | 'persistence'
  | 'host';

export class DeliveryError extends Error {
  readonly code: DeliveryErrorCode;

  constructor(message: string, code: DeliveryErrorCode) {
    super(message);
    this.code = code;
    this.name = 'DeliveryError';
  }
}

export interface DeliveryModuleOptions {
  port: DeliveryPort;
  store: OutboxStore;
  /** Owning host session. Events from any other session are rejected. */
  sessionId: string;
  /** This runtime generation. A fresh runtime uses a fresh id and outbox. */
  runtimeId: string;
  /**
   * Release the abort hold for `humanInput('trusted-rpc')`. Default false:
   * only interactive input releases the hold unless the host policy explicitly
   * treats RPC input as human provenance.
   */
  trustRpc?: boolean;
  now?: () => number;
  /** Injectable timer hooks for deterministic cooldown tests. */
  setTimer?: (callback: () => void, delayMs: number) => unknown;
  clearTimer?: (handle: unknown) => void;
  /** Stable batch id factory; defaults to an unpredictable id. */
  createBatchId?: (sequence: number) => string;
  maxPendingEvents?: number;
  maxBatchBytes?: number;
  outputCooldownMs?: number;
  maxAttempts?: number;
  /** Reports transport/host failures that cannot be thrown to a caller. */
  onError?: (error: unknown) => void;
}

interface NormalizedOptions {
  port: DeliveryPort;
  store: OutboxStore;
  sessionId: string;
  runtimeId: string;
  trustRpc: boolean;
  now: () => number;
  setTimer: (callback: () => void, delayMs: number) => unknown;
  clearTimer: (handle: unknown) => void;
  createBatchId: (sequence: number) => string;
  maxPendingEvents: number;
  maxBatchBytes: number;
  outputCooldownMs: number;
  maxAttempts: number;
  onError: (error: unknown) => void;
}

interface StoredRecord {
  event: ProcessEvent;
  evidence: Evidence;
}

interface PlannedBatch {
  id: string;
  eventIds: EventId[];
  content: string;
  triggerTurn: boolean;
  events: ProcessEvent[];
}

const SAFE_TOKEN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const TERMINAL_TOKEN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;
const CONTROL_CHARS = /[\u0000-\u001F\u007F-\u009F]/;
const MAX_EVENT_TEXT_BYTES = 64 * 1024;
const MAX_EXCERPT_BYTES = 1024;
const MAX_REASON_BYTES = 256;
const MAX_COALESCE_KEY_BYTES = 1024;
const MAX_SUPPRESSED_COUNT = 1_000_000_000;

function utf8Bytes(value: string): number {
  return Buffer.byteLength(value, 'utf8');
}

function requireToken(value: unknown, field: string): string {
  if (typeof value !== 'string' || !SAFE_TOKEN.test(value)) {
    throw new DeliveryError(
      `${field} must be a non-empty safe token matching ${SAFE_TOKEN.source}`,
      'validation',
    );
  }
  return value;
}

function requireAbsolutePath(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new DeliveryError(`${field} must be a non-empty absolute path`, 'validation');
  }
  if (!path.isAbsolute(value)) {
    throw new DeliveryError(`${field} must be absolute: ${value}`, 'validation');
  }
  if (CONTROL_CHARS.test(value)) {
    throw new DeliveryError(`${field} must not contain control characters`, 'validation');
  }
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function normalizeInline(value: string): string {
  return value.replace(/\s+/g, ' ').trim();
}

/** Truncate on a UTF-8 code point boundary and disclose the truncation. */
function truncateUtf8(value: string, maxBytes: number, marker: string): string {
  if (utf8Bytes(value) <= maxBytes) return value;
  const markerBytes = utf8Bytes(marker);
  if (maxBytes <= markerBytes) return '';
  let used = 0;
  let out = '';
  for (const character of value) {
    const size = utf8Bytes(character);
    if (used + size + markerBytes > maxBytes) break;
    out += character;
    used += size;
  }
  return out ? out + marker : '';
}
/** Host tool-call ids are provider-defined; only bound and strip controls. */
function requireTraceId(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.length === 0 || value.length > 256) {
    throw new DeliveryError(
      `${field} must be a non-empty string of at most 256 characters`,
      'validation',
    );
  }
  if (CONTROL_CHARS.test(value)) {
    throw new DeliveryError(`${field} must not contain control characters`, 'validation');
  }
  return value;
}


function validateTerminal(value: unknown): NonNullable<ProcessEvent['terminal']> {
  if (!isRecord(value)) {
    throw new DeliveryError('terminal fields are required for kind=terminal', 'validation');
  }
  if (typeof value.status !== 'string' || !TERMINAL_TOKEN.test(value.status)) {
    throw new DeliveryError('terminal.status must be a safe token', 'validation');
  }
  const exitCode = value.exitCode;
  if (exitCode !== null && (typeof exitCode !== 'number' || !Number.isInteger(exitCode))) {
    throw new DeliveryError('terminal.exitCode must be an integer or null', 'validation');
  }
  const signal = value.signal;
  if (signal !== null && (typeof signal !== 'string' || !TERMINAL_TOKEN.test(signal))) {
    throw new DeliveryError('terminal.signal must be a safe token or null', 'validation');
  }
  if (typeof value.reason !== 'string') {
    throw new DeliveryError('terminal.reason must be a string', 'validation');
  }
  const reason =
    truncateUtf8(normalizeInline(value.reason), MAX_REASON_BYTES, '…[truncated]') || 'unspecified';
  return { status: value.status, exitCode, signal, reason };
}

function validateEvent(event: ProcessEvent, sessionId: string, runtimeId: string): void {
  if (!isRecord(event)) throw new DeliveryError('event must be an object', 'validation');
  if (event.schema !== 1) throw new DeliveryError('event.schema must be 1', 'validation');
  requireToken(event.id, 'event.id');
  requireToken(event.jobId, 'event.jobId');
  if (!isRecord(event.owner)) throw new DeliveryError('event.owner is required', 'validation');
  requireToken(event.owner.sessionId, 'event.owner.sessionId');
  requireToken(event.owner.runtimeId, 'event.owner.runtimeId');
  requireToken(event.owner.anchorEntryId, 'event.owner.anchorEntryId');
  requireTraceId(event.owner.rootToolCallId, 'event.owner.rootToolCallId');
  if (event.owner.sessionId !== sessionId) {
    throw new DeliveryError(
      `event ${event.id} belongs to foreign session ${event.owner.sessionId}`,
      'scope',
    );
  }
  if (event.owner.runtimeId !== runtimeId) {
    throw new DeliveryError(
      `event ${event.id} belongs to foreign runtime ${event.owner.runtimeId}`,
      'scope',
    );
  }
  if (typeof event.createdAt !== 'number' || !Number.isFinite(event.createdAt) || event.createdAt < 0) {
    throw new DeliveryError('event.createdAt must be a non-negative timestamp', 'validation');
  }
  if (event.kind !== 'terminal' && event.kind !== 'pattern' && event.kind !== 'diagnostic') {
    throw new DeliveryError('event.kind must be terminal, pattern or diagnostic', 'validation');
  }
  if (event.notify !== 'turn' && event.notify !== 'context' && event.notify !== 'off') {
    throw new DeliveryError('event.notify must be turn, context or off', 'validation');
  }
  requireAbsolutePath(event.stdoutPath, 'event.stdoutPath');
  requireAbsolutePath(event.stderrPath, 'event.stderrPath');
  if (typeof event.text !== 'string') {
    throw new DeliveryError('event.text must be a string', 'validation');
  }
  if (utf8Bytes(event.text) > MAX_EVENT_TEXT_BYTES) {
    throw new DeliveryError(
      `event.text exceeds ${MAX_EVENT_TEXT_BYTES} UTF-8 bytes; excerpts are bounded upstream`,
      'validation',
    );
  }
  if (event.coalesceKey !== undefined) {
    if (
      typeof event.coalesceKey !== 'string' ||
      event.coalesceKey.length === 0 ||
      utf8Bytes(event.coalesceKey) > MAX_COALESCE_KEY_BYTES
    ) {
      throw new DeliveryError(
        `event.coalesceKey must be a non-empty string of at most ${MAX_COALESCE_KEY_BYTES} UTF-8 bytes`,
        'validation',
      );
    }
  }
  if (event.suppressedCount !== undefined) {
    if (
      typeof event.suppressedCount !== 'number' ||
      !Number.isInteger(event.suppressedCount) ||
      event.suppressedCount < 0 ||
      event.suppressedCount > MAX_SUPPRESSED_COUNT
    ) {
      throw new DeliveryError('event.suppressedCount must be a non-negative integer', 'validation');
    }
  }
  if (event.kind === 'terminal') {
    if (!event.terminal) {
      throw new DeliveryError('terminal fields are required for kind=terminal', 'validation');
    }
    validateTerminal(event.terminal);
  } else if (event.terminal !== undefined) {
    validateTerminal(event.terminal);
  }
}

/**
 * Mandatory model-visible fields: stable id, job id, kind, terminal status /
 * exit / signal / reason and both complete absolute log paths. Optional excerpt
 * text is added separately and may be truncated; these fields never are.
 */
function mandatoryFields(event: ProcessEvent): string {
  const parts = [`event=${event.id}`, `job=${event.jobId}`, `kind=${event.kind}`];
  if (event.terminal) {
    const terminal = event.terminal;
    parts.push(
      `status=${terminal.status}`,
      `exit=${terminal.exitCode === null ? 'none' : String(terminal.exitCode)}`,
      `signal=${terminal.signal === null ? 'none' : terminal.signal}`,
      `reason=${JSON.stringify(terminal.reason)}`,
    );
  }
  if (event.pattern !== undefined) parts.push(`pattern=${JSON.stringify(event.pattern)}`, `stream=${event.stream ?? "stdout"}`);
  if (event.code !== undefined) parts.push(`code=${JSON.stringify(event.code)}`, `stream=${event.stream ?? "unknown"}`);
  parts.push(`stdout=${event.stdoutPath}`, `stderr=${event.stderrPath}`);
  if (event.suppressedCount !== undefined && event.suppressedCount > 0) {
    parts.push(`coalesced=${event.suppressedCount}`);
  }
  return parts.join(' ');
}

export function renderEventLine(event: ProcessEvent, maxBatchBytes: number): string {
  const header = mandatoryFields(event);
  const headerBytes = utf8Bytes(header);
  if (headerBytes > maxBatchBytes) {
    throw new DeliveryError(
      `event ${event.id} mandatory fields need ${headerBytes} bytes, above the ${maxBatchBytes}-byte batch limit; refusing to cut IDs, status or log paths`,
      'oversize',
    );
  }
  const excerpt = normalizeInline(event.text);
  if (!excerpt) return header;
  const overhead = utf8Bytes(' text=') + 2; // ` text=` plus JSON quotes
  const available = maxBatchBytes - headerBytes - overhead;
  if (available < 16) return header;
  const cap = Math.min(available, MAX_EXCERPT_BYTES);
  const quoted = JSON.stringify(truncateUtf8(excerpt, cap, '…[truncated]'));
  const line = `${header} text=${quoted}`;
  return utf8Bytes(line) <= maxBatchBytes ? line : header;
}

function compareForBatch(a: ProcessEvent, b: ProcessEvent, depth: (event: ProcessEvent) => number): number {
  const rank = (e: ProcessEvent) => e.kind === 'terminal' ? (depth(e) ? 1 : 0) :
    e.kind === 'diagnostic' ? 2 : e.coalesceKey === undefined ? 3 : 4;
  const priority = rank(a) - rank(b);
  if (priority !== 0) return priority;
  if (a.createdAt !== b.createdAt) return a.createdAt - b.createdAt;
  return a.id.localeCompare(b.id);
}

/** Oldest pending row first, for bounded terminal-priority overflow retirement. */
function comparePendingForOverflow(a: StoredRecord, b: StoredRecord): number {
  if (a.evidence.recordedAt !== b.evidence.recordedAt) {
    return a.evidence.recordedAt - b.evidence.recordedAt;
  }
  if (a.event.createdAt !== b.event.createdAt) return a.event.createdAt - b.event.createdAt;
  return a.event.id.localeCompare(b.event.id);
}

/** Disclose terminal-priority eviction without dropping IDs, status or paths. */
function withBudgetDisclosure(text: string, count: number): string {
  const suffix = ` budget_retired=${count}`;
  const room = MAX_EVENT_TEXT_BYTES - utf8Bytes(suffix);
  const bounded =
    utf8Bytes(text) > room ? truncateUtf8(text, room, '…[truncated]') : text;
  return `${bounded}${suffix}`;
}

function cloneEvidence(evidence: Evidence): Evidence {
  return {
    ...evidence,
    attempts: evidence.attempts.map((attempt) => ({ ...attempt })),
    accepted: evidence.accepted ? { ...evidence.accepted } : undefined,
    action: evidence.action ? { ...evidence.action } : undefined,
  };
}

function normalizeOptions(options: DeliveryModuleOptions): NormalizedOptions {
  if (!isRecord(options)) throw new DeliveryError('options are required', 'validation');
  const port = options.port;
  const store = options.store;
  if (!port || typeof port.snapshot !== 'function' || typeof port.send !== 'function') {
    throw new DeliveryError('options.port must implement snapshot() and send()', 'validation');
  }
  if (
    !store ||
    typeof store.append !== 'function' ||
    typeof store.list !== 'function' ||
    typeof store.updateEvidence !== 'function'
  ) {
    throw new DeliveryError(
      'options.store must implement append(), list() and updateEvidence()',
      'validation',
    );
  }
  const positiveInteger = (value: number | undefined, fallback: number, field: string, max: number) => {
    const result = value ?? fallback;
    if (!Number.isInteger(result) || result < 1 || result > max) {
      throw new DeliveryError(`${field} must be an integer between 1 and ${max}`, 'validation');
    }
    return result;
  };
  const outputCooldownMs = options.outputCooldownMs ?? DEFAULT_OUTPUT_COOLDOWN_MS;
  if (!Number.isFinite(outputCooldownMs) || outputCooldownMs < 0) {
    throw new DeliveryError('outputCooldownMs must be a non-negative number', 'validation');
  }
  return {
    port,
    store,
    sessionId: requireToken(options.sessionId, 'options.sessionId'),
    runtimeId: requireToken(options.runtimeId, 'options.runtimeId'),
    trustRpc: options.trustRpc === true,
    now: options.now ?? Date.now,
    setTimer: options.setTimer ?? ((callback, delay) => setTimeout(callback, delay)),
    clearTimer: options.clearTimer ?? ((handle) => clearTimeout(handle as NodeJS.Timeout)),
    createBatchId: options.createBatchId ?? ((sequence) => `batch-${sequence}-${randomUUID()}`),
    maxPendingEvents: positiveInteger(
      options.maxPendingEvents,
      DEFAULT_MAX_PENDING_EVENTS,
      'maxPendingEvents',
      4096,
    ),
    maxBatchBytes: positiveInteger(
      options.maxBatchBytes,
      DEFAULT_MAX_BATCH_BYTES,
      'maxBatchBytes',
      65_536,
    ),
    outputCooldownMs,
    maxAttempts: positiveInteger(options.maxAttempts, DEFAULT_MAX_ATTEMPTS, 'maxAttempts', 100),
    onError: options.onError ?? (() => undefined),
  };
}

class BoundedDeliveryModule implements DeliveryModule {
  private readonly config: NormalizedOptions;
  private readonly retiredAnchors = new Set<EntryId>();
  private readonly knownAnchors = new Set<EntryId>();

  private disposed = false;
  private adopted = false;
  private hold = false;
  private pause?: string;
  private awaitingBatch?: DeliveryBatch;
  private settleBatch?: DeliveryBatch;
  private currentReceipts = new Map<EventId, TranscriptReceipt>();
  private derivedWakes = 0;
  private repeatWakes = 0;
  private readonly repeatByJob = new Map<JobId, number>();
  private readonly repeatSpill = new Set<string>();
  private readonly unconfirmedAttempts = new Set<EventId>();
  private epoch = 0;

  /** True after an external boundary opened a dispatch window. */
  private boundaryOpen = false;
  /** True until the settle of a run started by our own turn wake. */
  private awaitingOwnSettled = false;
  private lastOutputWakeAt = Number.NEGATIVE_INFINITY;
  private batchSequence = 0;
  private probe: { handle: unknown } | undefined;

  private tail: Promise<void> = Promise.resolve();

  constructor(config: NormalizedOptions) {
    this.config = config;
  }

  private get store(): OutboxStore {
    return this.config.store;
  }
  // ---------------------------------------------------------------- public

  record(event: ProcessEvent): Promise<void> {
    return this.serial(async () => {
      this.assertNotDisposed();
      validateEvent(event, this.config.sessionId, this.config.runtimeId);
      const mandatoryBytes = utf8Bytes(mandatoryFields(event));
      if (mandatoryBytes > this.config.maxBatchBytes) {
        throw new DeliveryError(
          `event ${event.id} mandatory fields need ${mandatoryBytes} bytes, above the ${this.config.maxBatchBytes}-byte batch limit; refusing to cut IDs, status or log paths`,
          'oversize',
        );
      }
      await this.adoptExisting();
      const records = await this.store.list();
      if (records.some((record) => record.event.id === event.id) || await this.store.hasEvent?.(event.id)) {
        this.refreshKnownAnchors(records);
        return;
      }
      // Repeat output is coalesced durably: the newest event inherits the
      // suppressed count of the pending same-job/key/owner event it
      // supersedes, then the older row is retired as `coalesced` evidence.
      // Accepted and already-attempted rows are never merged or rewritten.
      const coalesceTargets =
        event.coalesceKey === undefined
          ? []
          : records.filter((record) => this.isCoalesceTarget(record, event));
      const inheritedSuppressed = coalesceTargets.reduce(
        (total, record) => total + (record.event.suppressedCount ?? 0) + 1,
        event.suppressedCount ?? 0,
      );
      let outgoing: ProcessEvent =
        coalesceTargets.length === 0 && event.suppressedCount === undefined
          ? event
          : {
              ...event,
              suppressedCount: Math.min(inheritedSuppressed, MAX_SUPPRESSED_COUNT),
            };

      // The budget counts rows that will remain pending after coalescing.
      // A terminal event must never be starved: at capacity it retires the
      // oldest never-attempted pattern rows (`budget-overflow`) and discloses
      // how many it displaced in its own model-visible text.
      const coalescedIds = new Set(coalesceTargets.map((record) => record.event.id));
      const effectivePending = records
        .filter((record) => this.isPendingForBudget(record))
        .filter((record) => !coalescedIds.has(record.event.id));
      let overflowVictims: StoredRecord[] = [];
      if (
        event.notify !== 'off' &&
        effectivePending.length >= this.config.maxPendingEvents
      ) {
        if (event.kind !== 'terminal') {
          throw new DeliveryError(
            `outbox already holds ${effectivePending.length} pending events (max ${this.config.maxPendingEvents}); event ${event.id} was not recorded`,
            'budget',
          );
        }
        const needed = effectivePending.length - this.config.maxPendingEvents + 1;
        overflowVictims = effectivePending
          .filter(
            (record) => record.event.kind === 'pattern' && record.evidence.attempts.length === 0,
          )
          .sort(comparePendingForOverflow)
          .slice(0, needed);
        if (overflowVictims.length < needed) {
          // Already-attempted rows may be in flight in the transcript and must
          // never be retired to make room. If the pending set cannot be brought
          // back under the budget, the new row is refused before anything is
          // appended or retired: capacity is never exceeded silently.
          throw new DeliveryError(
            `outbox already holds ${effectivePending.length} pending events (max ${this.config.maxPendingEvents}) and only ${overflowVictims.length} of the ${needed} rows needed to make room can be displaced; terminal event ${event.id} was not recorded`,
            'budget',
          );
        }
        if (overflowVictims.length > 0) {
          outgoing = {
            ...outgoing,
            text: withBudgetDisclosure(outgoing.text, overflowVictims.length),
          };
        }
      }

      await this.store.append(outgoing);
      this.refreshKnownAnchors(await this.store.list());
      if (coalesceTargets.length > 0) {
        await this.retireEvents(
          coalesceTargets.map((record) => record.event),
          'coalesced',
          false,
        );
      }
      if (overflowVictims.length > 0) {
        await this.retireEvents(
          overflowVictims.map((record) => record.event),
          'budget-overflow',
          false,
        );
      }
      if (this.retiredAnchors.has(outgoing.owner.anchorEntryId) || await this.store.isAnchorRetired?.(outgoing.owner.anchorEntryId)) {
        await this.retireEvents([outgoing], 'branch-diverged', false);
      }
    });
  }

  humanInput(source: 'interactive' | 'trusted-rpc'): void {
    if (this.disposed) return;
    const trusted = source === 'interactive' || (source === 'trusted-rpc' && this.config.trustRpc);
    if (!trusted) return;
    // A stale/disposed host context can throw; hold release must fail closed.
    const snapshot = this.snapshot();
    if (!snapshot || !this.scopeMatches(snapshot)) return;
    if (
      this.knownAnchors.size > 0 &&
      ![...this.knownAnchors].some((anchor) => snapshot.branchEntryIds.has(anchor))
    ) {
      return;
    }
    this.hold = false;
    this.pause = undefined;
    this.epoch++;
    this.derivedWakes = 0;
    this.repeatWakes = 0;
    this.repeatByJob.clear();
    this.repeatSpill.clear();
    this.unconfirmedAttempts.clear();
    this.awaitingOwnSettled = false;
    this.awaitingBatch = undefined;
    this.settleBatch = undefined;
    this.closeBoundary();
  }

  settled(event: { aborted: boolean; notificationInitiatedRun: boolean; outcome?: 'completed' | 'aborted' | 'error' }): void {
    if (this.disposed) return;
    const batch = this.awaitingBatch;
    this.awaitingBatch = undefined;
    this.awaitingOwnSettled = false;
    if (event.aborted || event.outcome === 'aborted') {
      this.hold = true;
      this.pause = 'abort — reply to resume';
      this.closeBoundary();
    } else if (event.outcome === 'error') {
      this.hold = true;
      this.pause = 'provider error — reply to continue';
      this.closeBoundary();
    } else if (batch || event.notificationInitiatedRun) {
      if (event.outcome === 'completed' && batch) this.settleBatch = batch;
      else {
        this.hold = true;
        this.pause = 'notification settle unconfirmed — reply to resume';
        this.closeBoundary();
      }
    }
  }

  safeIdle(_reason: 'external-event' | 'external-settle' | 'operation-finished'): Promise<void> {
    return this.quietly(async () => {
      if (this.disposed) return;
      await this.adoptExisting();
      await this.reconcile();
      if (this.disposed || this.hold || this.awaitingOwnSettled) return;
      const previous = this.settleBatch;
      if (previous) {
        this.settleBatch = undefined;
        const snapshot = this.snapshot();
        const confirmed = new Set(snapshot?.receipts
          .filter((r) => r.via !== 'tool_result' && r.batchId === previous.id && snapshot.branchEntryIds.has(r.entryId))
          .flatMap((r) => r.eventIds) ?? []);
        if (!previous.eventIds.some((id) => confirmed.has(id))) {
          this.hold = true;
          this.pause = 'notification not recorded — reply to resume';
          this.closeBoundary();
          return;
        }
        for (const id of previous.eventIds) if (!confirmed.has(id)) this.unconfirmedAttempts.add(id);
      }
      this.boundaryOpen = true;
      await this.attemptDispatch(false);
    });
  }

  private depth(event: ProcessEvent): number {
    return (event.owner.spawnEpoch ?? 0) < this.epoch ? 0 : event.owner.spawnDepth ?? 0;
  }

  private repeatKey(event: ProcessEvent): string {
    return `${event.jobId}\0${event.coalesceKey}`;
  }

  private blockReason(event: ProcessEvent): string | undefined {
    if (this.depth(event) > 3 || (this.depth(event) && this.derivedWakes >= 6)) return 'wake chain limit — reply to resume';
    if (event.coalesceKey !== undefined) {
      if (this.repeatWakes >= 6 || (this.repeatByJob.get(event.jobId) ?? 0) >= 3) return 'repeat wake limit — reply to resume';
      if (this.repeatSpill.has(this.repeatKey(event))) return 'repeat spill — reply to resume';
    }
    if (this.unconfirmedAttempts.has(event.id)) return 'notification not recorded — reply to resume';
  }

  async held(): Promise<{ count: number; reason: string } | undefined> {
    const records = (await this.store.list()).filter((row) => this.isPendingForBudget(row));
    if (this.pause) return { count: records.length, reason: this.pause };
    let reason: string | undefined;
    let count = 0;
    for (const { event, evidence } of records) {
      const blocked = this.blockReason(event) ??
        (evidence.attempts.length >= this.config.maxAttempts ? 'delivery attempts exhausted — inspect job' : undefined);
      if (blocked) { count++; reason ??= blocked; }
    }
    if (reason) return { count, reason };
  }

  async events(jobId: JobId): Promise<readonly StoredRecord[]> {
    requireToken(jobId, 'jobId');
    return this.store.listJob ? this.store.listJob(jobId, 64) :
      (await this.store.list()).filter((row) => row.event.jobId === jobId).slice(-64);
  }

  causalEpoch(): number { return this.epoch; }

  async findEvent(jobId: JobId, eventId: EventId): Promise<ProcessEvent | undefined> {
    return this.store.findEvent ? this.store.findEvent(jobId, eventId) :
      (await this.events(jobId)).find((row) => row.event.id === eventId)?.event;
  }

  branchChanged(): Promise<void> {
    return this.quietly(async () => {
      if (this.disposed) return;
      await this.adoptExisting();
      const snapshot = this.snapshot();
      this.closeBoundary();
      if (!snapshot || !this.scopeMatches(snapshot)) return; // cannot verify; do not guess
      const records = await this.store.list();
      const invalid = records
        .filter((record) => this.isPending(record))
        .filter((record) => !snapshot.branchEntryIds.has(record.event.owner.anchorEntryId));
      if (invalid.length > 0) {
        await this.retireEvents(
          invalid.map((record) => record.event),
          'branch-diverged',
        );
      }
      this.refreshKnownAnchors(await this.store.list());
    });
  }

  intentionalStop(jobId: JobId, reason: 'intentional-stop' | 'unwatched' = 'intentional-stop'): Promise<void> {
    return this.quietly(async () => {
      if (this.disposed) return;
      requireToken(jobId, 'jobId');
      await this.adoptExisting();
      const records = await this.store.list();
      const targets = records.filter(
        (record) => record.event.jobId === jobId && this.isPending(record),
      );
      if (targets.length > 0) {
        await this.retireEvents(
          targets.map((record) => record.event),
          reason,
        );
      }
      this.cancelProbe();
      this.refreshKnownAnchors(await this.store.list());
    });
  }

  async inspect(jobId?: JobId): Promise<readonly Evidence[]> {
    if (jobId !== undefined) requireToken(jobId, 'jobId');
    const records = jobId === undefined ? await this.store.list() : await this.events(jobId);
    return records
      .filter((record) => jobId === undefined || record.event.jobId === jobId)
      .map((record) => cloneEvidence(record.evidence));
  }

  dispose(): Promise<void> {
    if (this.disposed) return this.tail;
    // Fence synchronously before the first await.
    this.disposed = true;
    this.hold = true;
    this.boundaryOpen = false;
    this.awaitingOwnSettled = false;
    this.cancelProbe();
    const finish = this.tail.then(
      async () => this.retirePendingForDisposal(),
      async (error) => {
        this.reportError(error);
        await this.retirePendingForDisposal();
      },
    );
    this.tail = finish.then(
      () => undefined,
      (error) => {
        this.reportError(error);
      },
    );
    return this.tail;
  }

  // ------------------------------------------------------------- internals

  private serial<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.tail.then(operation, operation);
    this.tail = result.then(
      () => undefined,
      () => undefined,
    );
    return result;
  }

  /**
   * Serialize a background boundary operation and surface storage/host
   * failures through onError instead of rejecting an adapter that used
   * `void module.safeIdle(...)`. `record()` still rejects to the caller.
   */
  private quietly(operation: () => Promise<void>): Promise<void> {
    return this.serial(async () => {
      try {
        await operation();
      } catch (error) {
        this.reportError(error);
        this.closeBoundary();
      }
    });
  }

  private assertNotDisposed(): void {
    if (this.disposed) {
      throw new DeliveryError('delivery module is disposed', 'disposed');
    }
  }

  private snapshot(): HostSnapshot | undefined {
    try {
      return this.config.port.snapshot();
    } catch (error) {
      this.reportError(error);
      return undefined;
    }
  }

  private scopeMatches(snapshot: HostSnapshot): boolean {
    return (
      snapshot.sessionId === this.config.sessionId &&
      snapshot.runtimeId === this.config.runtimeId
    );
  }

  private reportError(error: unknown): void {
    try {
      this.config.onError(error);
    } catch {
      // A diagnostic hook must never take delivery down.
    }
  }

  /**
   * Any record found in this runtime directory before the module's first
   * operation belongs to an earlier runtime generation (or was left by a
   * crash). Mark it retired instead of replaying it.
   */
  private async adoptExisting(): Promise<void> {
    if (this.adopted) return;
    this.adopted = true;
    try {
      const records = await this.store.list();
      for (const record of records) {
        if (record.evidence.accepted || record.evidence.retired) continue;
        await this.store.updateEvidence(record.event.id, {
          ...record.evidence,
          retired: 'runtime-disposed',
        });
      }
      this.refreshKnownAnchors(records);
    } catch (error) {
      this.adopted = false;
      throw error;
    }
  }

  private isPending(record: StoredRecord): boolean {
    return !record.evidence.accepted && !record.evidence.retired;
  }

  /** Budget excludes `off` rows: they are retained evidence, never delivery. */
  private isPendingForBudget(record: StoredRecord): boolean {
    return this.isPending(record) && record.event.notify !== 'off';
  }

  /**
   * A pending counterpart for durable repeat coalescing. Only a never-attempted
   * row may be superseded: accepted or in-flight evidence is never rewritten
   * or retired by a later occurrence.
   */
  private isCoalesceTarget(record: StoredRecord, event: ProcessEvent): boolean {
    const candidate = record.event;
    return (
      this.isPendingForBudget(record) &&
      record.evidence.attempts.length === 0 &&
      candidate.id !== event.id &&
      candidate.coalesceKey !== undefined &&
      candidate.coalesceKey === event.coalesceKey &&
      candidate.jobId === event.jobId &&
      candidate.kind === event.kind &&
      candidate.notify === event.notify &&
      candidate.owner.sessionId === event.owner.sessionId &&
      candidate.owner.runtimeId === event.owner.runtimeId &&
      candidate.owner.anchorEntryId === event.owner.anchorEntryId
    );
  }
  private isSendable(record: StoredRecord): boolean {
    if (!this.isPendingForBudget(record)) return false;
    if (this.retiredAnchors.has(record.event.owner.anchorEntryId) || this.blockReason(record.event)) return false;
    if (this.currentReceipts.get(record.event.id)?.visible) return false;
    return record.evidence.attempts.length < this.config.maxAttempts;
  }

  private refreshKnownAnchors(records: readonly StoredRecord[]): void {
    this.knownAnchors.clear();
    if (this.store.isAnchorRetired) {
      const visible = new Set(records.map((r) => r.event.owner.anchorEntryId));
      for (const anchor of this.retiredAnchors) if (!visible.has(anchor)) this.retiredAnchors.delete(anchor);
    }
    const activeRepeatKeys = new Set(records.filter((r) => this.isPendingForBudget(r) && r.event.coalesceKey !== undefined).map((r) => this.repeatKey(r.event)));
    for (const key of this.repeatSpill) if (!activeRepeatKeys.has(key)) this.repeatSpill.delete(key);
    const activeIds = new Set(records.filter((r) => this.isPendingForBudget(r)).map((r) => r.event.id));
    for (const id of this.unconfirmedAttempts) if (!activeIds.has(id)) this.unconfirmedAttempts.delete(id);
    for (const record of records) {
      if (this.isPending(record)) this.knownAnchors.add(record.event.owner.anchorEntryId);
    }
  }

  private async reconcile(): Promise<void> {
    const records = await this.store.list();
    if (this.disposed) return;
    const snapshot = this.snapshot();
    if (!snapshot || !this.scopeMatches(snapshot)) return;
    this.currentReceipts.clear();
    // Index receipts once per boundary, not once per event; evidence can be
    // old (completed) or just a still-visible but unprocessed tool result.
    const byEvent = new Map<EventId, TranscriptReceipt[]>();
    const hotIds = new Set(records.filter((row) => this.isPending(row) ||
      (row.evidence.inBranch?.via === 'notification' && !row.evidence.postEntryAssistantCompleted)).map((row) => row.event.id));
    for (const receipt of snapshot.receipts) {
      if (!snapshot.branchEntryIds.has(receipt.entryId)) continue;
      for (const id of receipt.eventIds) {
        if (!hotIds.has(id)) continue;
        const rows = byEvent.get(id) ?? [];
        rows.push(receipt);
        byEvent.set(id, rows);
      }
    }
    let changed = false;
    for (const record of records) {
      if (record.evidence.accepted) {
        const recorded = byEvent.get(record.event.id)?.find((receipt) => receipt.entryId === record.evidence.accepted?.entryId);
        if (recorded?.completed && !record.evidence.postEntryAssistantCompleted) {
          await this.store.updateEvidence(record.event.id, { ...record.evidence, postEntryAssistantCompleted: true });
          changed = true;
        }
        continue;
      }
      if (!this.isPending(record) || !snapshot.branchEntryIds.has(record.event.owner.anchorEntryId)) continue;
      const receipts = byEvent.get(record.event.id) ?? [];
      const notification = receipts.find((receipt) => receipt.via !== 'tool_result' &&
        record.evidence.attempts.some((attempt) => attempt.batchId === receipt.batchId));
      const direct = receipts.filter((receipt) => receipt.via === 'tool_result');
      const receipt = notification ?? direct.find((r) => r.completed) ?? direct.find((r) => r.visible) ?? direct.at(-1);
      if (!receipt) continue;
      this.currentReceipts.set(record.event.id, receipt);
      const durable = !!notification || receipt.completed === true;
      if (!durable && record.evidence.inBranch?.entryId === receipt.entryId) continue;
      const at = record.evidence.inBranch?.entryId === receipt.entryId ? record.evidence.inBranch.at : this.config.now();
      await this.store.updateEvidence(record.event.id, {
        ...record.evidence,
        inBranch: { entryId: receipt.entryId, at, via: receipt.via ?? 'notification' },
        postEntryAssistantCompleted: receipt.completed || undefined,
        ...(durable ? { accepted: { entryId: receipt.entryId, batchId: receipt.batchId, at } } : {}),
      });
      changed = true;
    }
    if (changed) this.refreshKnownAnchors(await this.store.list());
  }

  private async retireEvents(
    events: readonly ProcessEvent[],
    reason: NonNullable<Evidence['retired']>,
    rememberAnchors = reason === 'branch-diverged',
  ): Promise<void> {
    if (events.length === 0) return;
    const records = await this.store.list();
    const byId = new Map(records.map((record) => [record.event.id, record]));
    for (const event of events) {
      const record = byId.get(event.id);
      if (!record || record.evidence.accepted || record.evidence.retired) continue;
      await this.store.updateEvidence(event.id, {
        ...record.evidence,
        retired: reason,
      });
      if (rememberAnchors) {
        await this.store.retireAnchor?.(event.owner.anchorEntryId);
        this.retiredAnchors.add(event.owner.anchorEntryId);
      }
    }
    if (rememberAnchors) {
      for (const event of events) this.retiredAnchors.add(event.owner.anchorEntryId);
    }
    this.refreshKnownAnchors(await this.store.list());
  }

  private planBatch(events: readonly ProcessEvent[]): PlannedBatch | undefined {
    if (events.length === 0) return undefined;
    const sorted = [...events].sort((a, b) => compareForBatch(a, b, (e) => this.depth(e)));
    const head = sorted[0];
    const triggerTurn = head.notify === 'turn';
    const candidates = sorted.filter((event) => (event.notify === 'turn') === triggerTurn);
    const chosen: ProcessEvent[] = [];
    const lines: string[] = [];
    let bytes = 0;
    for (const event of candidates) {
      let line: string;
      try {
        const stderr = event.terminal ? this.config.port.failurePreview?.(event) : undefined;
        const display = stderr ? { ...event, text: event.text + " stderr=" + JSON.stringify(stderr) } : event;
        line = renderEventLine(display, this.config.maxBatchBytes);
      } catch (error) {
        // record() already refused an oversize event; if it reaches planning,
        // skip rather than cut its paths and let a later operation retire it.
        this.reportError(error);
        continue;
      }
      const cost = utf8Bytes(line) + (lines.length > 0 ? 1 : 0);
      if (bytes + cost > this.config.maxBatchBytes) break;
      chosen.push(event);
      lines.push(line);
      bytes += cost;
    }
    if (chosen.length === 0) return undefined;
    const sequence = this.batchSequence++;
    const id = this.config.createBatchId(sequence);
    if (typeof id !== 'string' || id.length === 0) {
      throw new DeliveryError('createBatchId returned an empty id', 'validation');
    }
    return {
      id,
      eventIds: chosen.map((event) => event.id),
      content: lines.join('\n'),
      triggerTurn,
      events: chosen,
    };
  }

  private async persistAttempts(
    events: readonly ProcessEvent[],
    batchId: string,
    wake: boolean,
  ): Promise<void> {
    const records = await this.store.list();
    const byId = new Map(records.map((record) => [record.event.id, record.evidence]));
    const at = this.config.now();
    for (const event of events) {
      const evidence = byId.get(event.id);
      if (!evidence) {
        throw new DeliveryError(
          `outbox lost event ${event.id} before dispatch`,
          'persistence',
        );
      }
      await this.store.updateEvidence(event.id, {
        ...evidence,
        attempts: [...evidence.attempts, { batchId, at, wake }],
      });
    }
  }

  /**
   * One dispatch attempt for the currently open external boundary.
   * Order: snapshot, list, retire invalid ancestry, plan, cooldown, persist
   * attempts (awaits), fresh snapshot, final synchronous guard, send.
   */
  private async attemptDispatch(isProbe: boolean): Promise<void> {
    if (this.disposed || !this.boundaryOpen) return;
    if (this.hold) {
      this.closeBoundary();
      return;
    }
    const initial = this.snapshot();
    if (!initial || !this.scopeMatches(initial) || !this.idleReady(initial)) {
      this.closeBoundary();
      return;
    }

    let records = await this.store.list();
    if (this.disposed) return;

    const invalid = records
      .filter((record) => this.isPendingForBudget(record))
      .filter((record) => !initial.branchEntryIds.has(record.event.owner.anchorEntryId));
    if (invalid.length > 0) {
      await this.retireEvents(
        invalid.map((record) => record.event),
        'branch-diverged',
      );
      records = await this.store.list();
      if (this.disposed) return;
    }

    this.refreshKnownAnchors(records);
    const eligible = records.filter((record) => this.isSendable(record));
    const waitUntil = this.lastOutputWakeAt + this.config.outputCooldownMs;
    const cooling = this.config.now() < waitUntil;
    const candidates = eligible.filter(({ event }) => !cooling || event.notify !== 'turn' || event.coalesceKey === undefined);
    if (!candidates.length && eligible.length && cooling && !isProbe) {
      this.scheduleProbe(waitUntil - this.config.now());
      return;
    }
    if (candidates.length === 0) {
      this.closeBoundary();
      return;
    }

    const batch = this.planBatch(candidates.map((record) => record.event));
    if (!batch) {
      this.closeBoundary();
      return;
    }

    try {
      await this.persistAttempts(batch.events, batch.id, batch.triggerTurn);
    } catch (error) {
      this.closeBoundary();
      throw error;
    }
    if (this.disposed) return;

    // Fresh snapshot AFTER the last await. Everything below until send() is
    // one synchronous section: no interleaving, no enqueue while busy.
    const snapshot = this.snapshot();
    if (!snapshot) {
      this.closeBoundary();
      return;
    }
    if (!this.scopeMatches(snapshot) || this.hold || !this.boundaryOpen) {
      this.closeBoundary();
      return;
    }
    if (!this.idleReady(snapshot)) {
      this.closeBoundary();
      return;
    }
    const missingAnchors = batch.events.filter(
      (event) => !snapshot.branchEntryIds.has(event.owner.anchorEntryId),
    );
    if (missingAnchors.length > 0) {
      await this.retireEvents(missingAnchors, 'branch-diverged');
      this.closeBoundary();
      return;
    }
    if (
      batch.events.some((event) => {
        const record = records.find((candidate) => candidate.event.id === event.id);
        return snapshot.receipts.some((r) => snapshot.branchEntryIds.has(r.entryId) && r.eventIds.includes(event.id) &&
          (r.via === 'tool_result' ? r.completed || r.visible : record?.evidence.attempts.some((a) => a.batchId === r.batchId)));
      })
    ) {
      this.closeBoundary();
      return;
    }

    const deliveryBatch: DeliveryBatch = {
      id: batch.id,
      eventIds: batch.eventIds,
      content: batch.content,
      triggerTurn: batch.triggerTurn,
      spawnDepth: Math.max(...batch.events.map((event) => this.depth(event))) + 1,
    };
    try {
      this.config.port.send(deliveryBatch);
    } catch (error) {
      // sendMessage returns void; a throw proves nothing was accepted. Retain
      // the durable row and the recorded attempt; retry only at a later
      // genuine external boundary, bounded by maxAttempts.
      this.reportError(error);
      this.closeBoundary();
      return;
    }

    this.boundaryOpen = false;
    this.cancelProbe();
    if (batch.triggerTurn) {
      this.awaitingOwnSettled = true;
      this.awaitingBatch = deliveryBatch;
      if (deliveryBatch.spawnDepth! > 1) this.derivedWakes++;
      const included = new Set(batch.eventIds);
      const repeatJobs = new Set(batch.events.filter((event) => event.coalesceKey !== undefined).map((event) => event.jobId));
      for (const { event } of candidates) {
        if (event.notify === 'turn' && event.coalesceKey !== undefined && !included.has(event.id)) this.repeatSpill.add(this.repeatKey(event));
      }
      if (repeatJobs.size) {
        this.lastOutputWakeAt = this.config.now();
        this.repeatWakes++;
        for (const job of repeatJobs) this.repeatByJob.set(job, (this.repeatByJob.get(job) ?? 0) + 1);
      }
    }
  }

  private idleReady(snapshot: HostSnapshot): boolean {
    return snapshot.idle === true && snapshot.pendingMessages === false;
  }

  private scheduleProbe(delayMs: number): void {
    if (this.probe !== undefined || this.disposed) return;
    const delay = Math.max(1, Math.ceil(delayMs));
    const handle = this.config.setTimer(() => {
      this.probe = undefined;
      void this.serial(async () => {
        if (
          this.disposed ||
          !this.boundaryOpen ||
          this.hold ||
          this.awaitingOwnSettled
        ) {
          this.closeBoundary();
          return;
        }
        await this.reconcile();
        await this.attemptDispatch(true);
      }).catch((error) => this.reportError(error));
    }, delay);
    this.probe = { handle };
  }

  private cancelProbe(): void {
    if (this.probe === undefined) return;
    const { handle } = this.probe;
    this.probe = undefined;
    try {
      this.config.clearTimer(handle);
    } catch {
      // Ignore timer teardown errors; the probe rechecks fences when it fires.
    }
  }

  private closeBoundary(): void {
    this.boundaryOpen = false;
    this.cancelProbe();
  }

  private async retirePendingForDisposal(): Promise<void> {
    // No host ctx access here: only durable store reads/writes.
    const records = await this.store.list();
    for (const record of records) {
      if (record.evidence.accepted || record.evidence.retired) continue;
      await this.store.updateEvidence(record.event.id, {
        ...record.evidence,
        retired: 'runtime-disposed',
      });
    }
  }
}

/**
 * Create one delivery module for one runtime generation. The outbox must be
 * the runtime's private directory; creation performs no I/O and starts no
 * timer. A reopened runtime retires pre-existing pending rows on first use.
 */
export function createDeliveryModule(options: DeliveryModuleOptions): DeliveryModule {
  return new BoundedDeliveryModule(normalizeOptions(options));
}
