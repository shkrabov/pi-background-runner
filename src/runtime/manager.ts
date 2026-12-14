/**
 * Linux process runtime (pure Node, no Pi imports).
 *
 * Entry point:
 *   createProcessManager(options: ManagerOptions): ProcessManager
 *
 * The manager owns spawn, full pipe capture, bounded literal matching, verified
 * process-group cleanup and private job files. Delivery/ownership policy lives
 * in the Pi adapter; this file never reads Pi state and never signals from
 * persisted metadata.
 *
 * Terminal processing order:
 *   open logs -> initial metadata -> spawn(detached) -> record token
 *   -> accept -> capture while running -> on leader exit:
 *        cleanup group (TERM -> grace -> KILL) -> bounded pipe drain
 *        -> matcher flush -> final metadata -> events -> callbacks
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import type {
  CleanupStatus,
  InspectedJob,
  InspectOptions,
  JobEvent,
  JobRecord,
  ManagerOptions,
  ProcessManager,
  StartHooks,
  StartRequest,
  Stream,
} from './types.ts';
import { RuntimeError } from './errors.ts';
import {
  appendEventLine,
  ensureRuntimeDir,
  LOG_FILE_MODE,
  PREVIEW_MAX_BYTES,
  readPreview,
  removeStartArtifacts,
  resolveJobPaths,
  validateHooks,
  validateInspectOptions,
  validateStart,
  writeMetaAtomic,
  type JobPaths,
  type ValidatedStart,
} from './files.ts';
import { PipeCapture, type CaptureDiagnostic } from './capture.ts';
import { BoundedMatcher, type MatchReport } from './matcher.ts';
import {
  cleanupGroup,
  isClean as cleanupIsClean,
  readStat,
  scanGroup,
  type CleanupEvidence,
} from './proc.ts';
import { createWatchdog, type Watchdog, type WatchdogEntry } from './watchdog.ts';

const MARKER_ENV = 'PI_PROCESSES_LOCAL_JOB_TOKEN';
const MAX_LIVE_JOBS = 16;
const MAX_RECORDS = 128;
const DEFAULT_STOP_GRACE_MS = 500;
const DEFAULT_KILL_WAIT_MS = 250;
const DEFAULT_DRAIN_IDLE_MS = 100;
const MIN_SHUTDOWN_BUDGET_MS = 1200;

type FinalCause = 'natural' | 'stop' | 'timeout';
type LeaderExit = { code: number | null; signal: string | null };
type EventPayload = Omit<JobEvent, 'id' | 'jobId' | 'at' | 'record'> & { at?: number };

interface InternalJob {
  request: ValidatedStart;
  paths: JobPaths;
  record: JobRecord;
  hooks: StartHooks;
  capture: PipeCapture;
  matcher: BoundedMatcher | null;
  child: ChildProcess | null;
  accepted: boolean;
  terminal: boolean;
  cause: FinalCause | null;
  pendingCause: 'stop' | 'timeout' | null;
  leaderExit: LeaderExit | null;
  exitAt: number | null;
  exitPromise: Promise<LeaderExit | null>;
  resolveExit: (value: LeaderExit | null) => void;
  deadlineAt: number | null;
  timeoutTimer?: NodeJS.Timeout;
  finalizePromise?: Promise<JobRecord>;
  cleanupPromise?: Promise<CleanupEvidence>;
  cleanupResult?: CleanupEvidence;
  eventSeq: number;
  earlyEvents: EventPayload[];
  persistenceNoted: boolean;
  matcherNoted: boolean;
  streamsEnded: boolean;
  /** Random value of MARKER_ENV, inherited by all descendants. */
  marker: string;
  /** (pid, starttime) evidence for the session leader. */
  tokens: Map<number, string>;
  leaderToken?: string;
  abandonPromise?: Promise<void>;
  startupSettled: Promise<void>;
  resolveStartup: () => void;
}

interface NormalizedOptions {
  verifyLaunch?: ManagerOptions['verifyLaunch'];
  storagePressure?: ManagerOptions['storagePressure'];
  onStorageChange?: ManagerOptions['onStorageChange'];
  sessionId: string;
  runtimeId: string;
  runtimeDir: string;
  stopGraceMs: number;
  killWaitMs: number;
  drainIdleMs: number;
  watchdog: boolean;
  maxRunning: number;
}

function invalidOptions(field: string, reason: string): RuntimeError {
  return new RuntimeError('invalid_options', `${field}: ${reason}`, { field });
}

function requireSegment(value: unknown, field: string): string {
  if (typeof value !== 'string') throw invalidOptions(field, 'must be a string');
  if (!/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(value)) {
    throw invalidOptions(field, 'must be an opaque segment without path separators or traversal');
  }
  return value;
}

function positiveInt(value: unknown, field: string, fallback: number): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isInteger(value) || value <= 0 || value > 600_000) {
    throw invalidOptions(field, 'must be a positive integer <= 600000');
  }
  return value;
}

function normalizeOptions(options: ManagerOptions): NormalizedOptions {
  if (!options || typeof options !== 'object') throw invalidOptions('options', 'must be an object');
  if (typeof options.runtimeDir !== 'string' || options.runtimeDir.length === 0) {
    throw invalidOptions('runtimeDir', 'must be an absolute path');
  }
  if (options.runtimeDir.includes('\0')) throw invalidOptions('runtimeDir', 'must not contain NUL');
  if (!options.runtimeDir.startsWith('/')) throw invalidOptions('runtimeDir', 'must be an absolute path');
  if (options.watchdog !== undefined && typeof options.watchdog !== 'boolean') {
    throw invalidOptions('watchdog', 'must be a boolean');
  }
  const maxRunning = positiveInt(options.maxRunning, 'maxRunning', MAX_LIVE_JOBS);
  if (maxRunning > 1024) throw invalidOptions('maxRunning', 'must be <= 1024');
  return {
    verifyLaunch: options.verifyLaunch,
    storagePressure: options.storagePressure,
    onStorageChange: options.onStorageChange,
    sessionId: requireSegment(options.sessionId, 'sessionId'),
    runtimeId: requireSegment(options.runtimeId, 'runtimeId'),
    runtimeDir: options.runtimeDir,
    stopGraceMs: positiveInt(options.stopGraceMs, 'stopGraceMs', DEFAULT_STOP_GRACE_MS),
    killWaitMs: positiveInt(options.killWaitMs, 'killWaitMs', DEFAULT_KILL_WAIT_MS),
    drainIdleMs: positiveInt(options.drainIdleMs, 'drainIdleMs', DEFAULT_DRAIN_IDLE_MS),
    watchdog: options.watchdog ?? true,
    maxRunning,
  };
}

function cloneRecord<T>(value: T): T {
  return structuredClone(value);
}

/** Race a promise against a cleared timer, so completed paths leave no handle. */
function withTimeout<T>(promise: Promise<T>, ms: number, fallback: () => T): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => resolve(fallback()), ms);
    timer.unref?.();
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (err) => {
        clearTimeout(timer);
        reject(err);
      },
    );
  });
}

class RuntimeManager implements ProcessManager {
  private readonly options: NormalizedOptions;
  private readonly records = new Map<string, InternalJob>();
  private watchdog: Watchdog | null = null;
  private shuttingDown = false;
  private callbacksClosed = false;
  private shutdownPromise?: Promise<{ ms: number; jobs: Array<{ id: string; cleanup: CleanupStatus }> }>;

  constructor(options: ManagerOptions) {
    this.options = normalizeOptions(options);
  }

  private storageTimer?: NodeJS.Timeout;
  private checking?: Promise<void>;
  private pressure?: string;
  private checkedAt = 0;
  private written = 0;

  private checkStorage(): Promise<void> {
    if (this.checking) return this.checking;
    const check = this.options.storagePressure;
    if (!check || this.shuttingDown) return Promise.resolve();
    this.checkedAt = Date.now();
    this.written = 0;
    this.checking = check().catch(() => 'cannot verify free space or shared storage usage').then(reason => {
      this.pressure = reason;
      for (const job of this.records.values()) {
        if (!job.terminal) job.capture.setPressure(reason);
      }
    }).finally(() => { this.checking = undefined; });
    return this.checking;
  }

  private monitorStorage(): void {
    if (!this.options.storagePressure || this.storageTimer || this.shuttingDown) return;
    this.storageTimer = setInterval(() => {
      if (![...this.records.values()].some(job => !job.terminal)) {
        clearInterval(this.storageTimer);
        this.storageTimer = undefined;
      } else if (this.written || this.pressure ||
          [...this.records.values()].some(job => !job.terminal && job.record.capture.paused)) {
        void this.checkStorage();
      }
    }, 2000);
    this.storageTimer.unref();
  }

  private watchdogEntries(): WatchdogEntry[] {
    const entries: WatchdogEntry[] = [];
    for (const job of this.records.values()) {
      if (job.terminal && cleanupIsClean(job.record.cleanup)) continue;
      if (!job.record.pgid) continue;
      const entry: WatchdogEntry = { pgid: job.record.pgid, marker: job.marker };
      if (job.leaderToken) entry.token = job.leaderToken;
      entries.push(entry);
    }
    return entries;
  }

  private ensureWatchdog(): Watchdog {
    if (!this.watchdog) {
      this.watchdog = createWatchdog({ enabled: this.options.watchdog, runtimeDir: this.options.runtimeDir });
    }
    return this.watchdog;
  }

  private updateWatchdog(): void {
    if (!this.watchdog) return;
    const ok = this.watchdog.update(this.watchdogEntries());
    const status = ok && this.watchdog.status === 'armed' ? 'armed' : 'unavailable';
    for (const job of this.records.values()) {
      if (job.accepted) job.record.crashCleanup = job.cleanupResult?.status === 'unknown' ? 'unavailable' : status;
    }
  }

  private liveCount(): number {
    let count = 0;
    for (const job of this.records.values()) if (!job.terminal || !cleanupIsClean(job.record.cleanup)) count += 1;
    return count;
  }

  private assertCapacity(): void {
    // Only clean terminal records can leave the hot cache; never a launch or authority.
    for (const [id, job] of this.records) {
      if (this.records.size < MAX_RECORDS) break;
      if (job.terminal && cleanupIsClean(job.record.cleanup)) this.records.delete(id);
    }
    const live = this.liveCount();
    if (live >= this.options.maxRunning) {
      throw new RuntimeError('capacity', `at most ${this.options.maxRunning} live jobs`, {
        live,
        maxLive: this.options.maxRunning,
      });
    }
  }

  private safeCall(job: InternalJob, fn: () => void): void {
    if (this.callbacksClosed) return;
    try {
      const result = fn() as unknown;
      // The interface is synchronous, but a user-supplied async callback must
      // not become an unhandled rejection that takes down the host.
      if (result && typeof (result as { then?: unknown }).then === 'function') {
        (result as Promise<unknown>).catch(() => {});
      }
    } catch {
      // Runtime callbacks must never throw into capture or the terminal path.
    }
  }

  private persistMeta(job: InternalJob): boolean {
    if (!job.accepted) return false;
    try {
      writeMetaAtomic(job.paths, job.record);
      return true;
    } catch {
      this.notePersistenceFailure(job);
      return false;
    }
  }

  private persistEvent(job: InternalJob, event: JobEvent): boolean {
    try {
      appendEventLine(job.paths, event);
      return true;
    } catch {
      this.notePersistenceFailure(job);
      return false;
    }
  }

  private notePersistenceFailure(job: InternalJob): void {
    if (job.persistenceNoted) return;
    job.persistenceNoted = true;
    job.capture.noteExternalDiagnostic('meta', 'metadata_write_failed', 0);
    job.record.capture = job.capture.health();
    // Best-effort metadata retry is deliberately skipped: the disk condition is
    // likely persistent and the diagnostic event below is the visible signal.
    this.emitEvent(job, { kind: 'diagnostic', code: 'metadata_write_failed' });
  }

  private noteMatcherFailure(job: InternalJob): void {
    if (job.matcherNoted) return;
    job.matcherNoted = true;
    job.capture.noteExternalDiagnostic('matcher', 'matcher_error', 0);
    job.record.capture = job.capture.health();
    this.emitEvent(job, { kind: 'diagnostic', code: 'matcher_error' });
  }

  private emitEvent(job: InternalJob, payload: EventPayload): void {
    if (!job.accepted) {
      job.earlyEvents.push(payload);
      return;
    }
    const { at, ...rest } = payload;
    job.record.pendingEvents += 1;
    const event: JobEvent = {
      id: `${job.record.id}:evt:${(++job.eventSeq).toString(36)}`,
      jobId: job.record.id,
      at: at ?? Date.now(),
      record: cloneRecord(job.record),
      ...rest,
    };
    this.persistEvent(job, event);
    this.safeCall(job, () => job.hooks.onEvent(event));
  }

  private flushEarlyEvents(job: InternalJob): void {
    if (job.earlyEvents.length === 0) return;
    const pending = job.earlyEvents.splice(0);
    for (const payload of pending) this.emitEvent(job, payload);
  }

  private onCaptureDiagnostic(job: InternalJob, diagnostic: CaptureDiagnostic): void {
    if (!job || !job.record) return;
    job.record.capture = job.capture.health();
    if (job.accepted) this.persistMeta(job);
    let stream: Stream | undefined;
    if (diagnostic.stream === 'stdout' || diagnostic.stream === 'stderr') stream = diagnostic.stream;
    this.emitEvent(job, {
      kind: 'diagnostic',
      ...(stream ? { stream } : {}),
      code: diagnostic.code,
      at: diagnostic.at,
    });
  }

  private onChunk(job: InternalJob, stream: Stream, chunk: Buffer): void {
    if (this.options.storagePressure) {
      this.written += chunk.length;
      if (this.written >= 8 * 1024 * 1024 && Date.now() - this.checkedAt >= 250) void this.checkStorage();
    }
    if (!job.matcher) return;
    let reports: MatchReport[];
    try {
      reports = job.matcher.feed(stream, chunk);
    } catch {
      this.noteMatcherFailure(job);
      return;
    }
    for (const report of reports) this.reportMatch(job, report);
  }

  private reportMatch(job: InternalJob, report: MatchReport): void {
    this.emitEvent(job, {
      kind: 'pattern',
      stream: report.stream,
      pattern: report.pattern,
      excerpt: report.excerpt,
      excerptTruncated: report.excerptTruncated,
      ...(report.suppressedCount > 0 ? { suppressedCount: report.suppressedCount } : {}),
    });
  }

  private attachJobStreams(job: InternalJob): void {
    const child = job.child;
    if (!child) return;
    for (const stream of ['stdout', 'stderr'] as const) {
      const readable = stream === 'stdout' ? child.stdout : child.stderr;
      if (!readable) continue;
      readable.on('data', (chunk: Buffer) => this.onChunk(job, stream, chunk));
    }
  }

  private awaitSpawn(child: ChildProcess, signal: AbortSignal | undefined): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let settled = false;
      const cleanup = (): void => {
        child.removeListener('spawn', onSpawn);
        child.removeListener('error', onError);
        signal?.removeEventListener('abort', onAbort);
      };
      const finish = (fn: () => void): void => {
        if (settled) return;
        settled = true;
        cleanup();
        fn();
      };
      const onSpawn = (): void => finish(resolve);
      const onError = (err: Error): void => finish(() => reject(err));
      const onAbort = (): void =>
        finish(() => reject(Object.assign(new Error('aborted during start'), { aborted: true })));
      child.once('spawn', onSpawn);
      child.once('error', onError);
      signal?.addEventListener('abort', onAbort, { once: true });
      if (signal?.aborted) onAbort();
    });
  }

  private abandonStart(job: InternalJob): Promise<void> {
    if (job.abandonPromise) return job.abandonPromise;
    job.abandonPromise = this.doAbandonStart(job);
    return job.abandonPromise;
  }

  private async doAbandonStart(job: InternalJob): Promise<void> {
    try {
      const pgid = job.record.pgid;
      if (pgid) {
        const evidence = await cleanupGroup({
          pgid,
          graceMs: Math.min(this.options.stopGraceMs, 500),
          killWaitMs: this.options.killWaitMs,
          identity: { markerVar: MARKER_ENV, markerValue: job.marker, tokens: job.tokens },
        });
        job.record.cleanup = evidence;
        if (!cleanupIsClean(evidence)) {
          // The caller lost the launch race, not ownership. Keep draining,
          // keep the watchdog entry and allow stop(id) to retry verification.
          job.accepted = true;
          job.pendingCause = 'stop';
          job.record.state = 'unknown';
          job.record.control = { available: false, reason: 'Unverified launch cleanup; retry stop by job ID' };
          job.record.capture = job.capture.health();
          this.persistMeta(job);
          if (job.leaderExit) void this.finalize(job, 'stop');
          throw new RuntimeError('cleanup_unverified',
            `Launch cancelled; ${job.record.id} may still be running. Retry process_stop with this ID.`,
            { jobId: job.record.id, pgid });
        }
      }
    } finally {
      try {
        if (!job.accepted) {
          job.capture.destroyStreams();
          job.capture.close();
        }
      } catch {}
      if (!job.accepted) {
        this.records.delete(job.record.id);
        removeStartArtifacts(job.paths);
      }
      this.updateWatchdog();
      job.resolveStartup();
    }
  }

  async start(request: StartRequest, hooks: StartHooks): Promise<JobRecord> {
    if (this.shuttingDown) throw new RuntimeError('shutting_down', 'the process runtime is shutting down');
    const realRuntimeDir = ensureRuntimeDir(this.options.runtimeDir);
    const req = validateStart(request, realRuntimeDir);
    const validatedHooks = validateHooks(hooks);
    if (validatedHooks.signal?.aborted) {
      throw new RuntimeError('aborted', 'start aborted before launch');
    }
    if (this.options.storagePressure && (this.checking || Date.now() - this.checkedAt >= 1000)) {
      await this.checkStorage();
      if (this.shuttingDown) throw new RuntimeError('shutting_down', 'the process runtime is shutting down');
      if (validatedHooks.signal?.aborted) throw new RuntimeError('aborted', 'start aborted before launch');
    }
    this.options.verifyLaunch?.();
    this.assertCapacity();
    if (!scanGroup(0).supported) {
      throw new RuntimeError('procfs_unavailable',
        'Cannot start a managed job: Linux procfs must be mounted at /proc in this PID namespace with readable process stats. No command was started.');
    }

    const paths = resolveJobPaths(req.jobDir);
    const watchdog = this.ensureWatchdog();
    const marker = randomBytes(16).toString('hex');
    let job!: InternalJob;
    const capture = new PipeCapture({
      paths: { stdout: paths.stdout, stderr: paths.stderr },
      onDiagnostic: (diagnostic) => this.onCaptureDiagnostic(job, diagnostic),
      onStorageChange: this.options.storagePressure ? reason => {
        job.record.capture = job.capture.health();
        if (job.accepted) this.persistMeta(job);
        this.safeCall(job, () => this.options.onStorageChange?.(cloneRecord(job.record), reason));
      } : undefined,
    });
    try {
      capture.open();
    } catch (err) {
      try {
        capture.close();
      } catch {}
      removeStartArtifacts(paths);
      throw new RuntimeError('prelaunch_fs', `cannot open job log files: ${(err as Error).message}`, { jobDir: req.jobDir });
    }

    const now = Date.now();
    const record: JobRecord = {
      id: req.id,
      runtimeId: this.options.runtimeId,
      sessionId: this.options.sessionId,
      command: req.command,
      cwd: req.cwd,
      ...(req.label !== undefined ? { label: req.label } : {}),
      acceptedAt: 0,
      startedAt: now,
      endedAt: null,
      deadlineAt: null,
      state: 'starting',
      exitCode: null,
      signal: null,
      cause: null,
      pid: null,
      pgid: null,
      logs: { stdout: paths.stdout, stderr: paths.stderr },
      capture: capture.health(),
      cleanup: { status: 'unknown' },
      crashCleanup: watchdog.status === 'armed' ? 'armed' : 'unavailable',
      control: { available: true },
      pendingEvents: 0,
    };

    let resolveExit: (value: LeaderExit | null) => void = () => {};
    const exitPromise = new Promise<LeaderExit | null>((resolve) => {
      resolveExit = resolve;
    });
    let resolveStartup: () => void = () => {};
    const startupSettled = new Promise<void>((resolve) => {
      resolveStartup = resolve;
    });

    job = {
      request: req,
      paths,
      record,
      hooks: validatedHooks,
      capture,
      matcher:
        req.patterns.length > 0
          ? new BoundedMatcher({ patterns: req.patterns, repeat: req.repeat, cooldownMs: req.cooldownMs })
          : null,
      child: null,
      accepted: false,
      terminal: false,
      cause: null,
      pendingCause: null,
      leaderExit: null,
      exitAt: null,
      exitPromise,
      resolveExit,
      deadlineAt: null,
      eventSeq: 0,
      earlyEvents: [],
      persistenceNoted: false,
      matcherNoted: false,
      streamsEnded: false,
      marker,
      tokens: new Map<number, string>(),
      startupSettled,
      resolveStartup,
    };

    try {
      writeMetaAtomic(paths, record);
    } catch (err) {
      capture.close();
      removeStartArtifacts(paths);
      throw new RuntimeError('prelaunch_fs', `cannot write initial job metadata: ${(err as Error).message}`, {
        jobDir: req.jobDir,
      });
    }
    this.records.set(req.id, job);

    let child: ChildProcess;
    try {
      child = spawn('/bin/bash', ['-c', req.command], {
        cwd: req.cwd,
        env: { ...process.env, [MARKER_ENV]: marker },
        detached: true,
        stdio: ['ignore', 'pipe', 'pipe'],
        windowsHide: true,
      });
    } catch (err) {
      await this.abandonStart(job);
      throw new RuntimeError('spawn_failed', `spawn failed: ${(err as Error).message}`, { jobId: req.id });
    }

    job.child = child;
    if (child.pid !== undefined) {
      record.pid = child.pid;
      record.pgid = child.pid;
      const early = readStat(child.pid);
      if (early) {
        job.tokens.set(early.pid, early.startTime);
        job.leaderToken = `${early.pid}:${early.startTime}`;
      }
      // Cover a crash during startup too, not only after acknowledgement.
      this.updateWatchdog();
    }
    record.startedAt = Date.now();

    child.once('exit', (code: number | null, signal: NodeJS.Signals | null) => {
      const exit: LeaderExit = { code, signal: signal ?? null };
      job.leaderExit = exit;
      job.exitAt = Date.now();
      job.resolveExit(exit);
      if (job.accepted) void this.finalize(job);
    });
    child.once('error', (err: Error) => {
      if (!job.accepted) return; // awaitSpawn/start handles pre-accept errors
      // A process error is not a capture error: keep the health fields orthogonal
      // and report it as a diagnostic event.
      this.emitEvent(job, {
        kind: 'diagnostic',
        code: (err as NodeJS.ErrnoException).code ?? 'process_error',
      });
    });
    capture.setPressure(this.pressure);
    this.monitorStorage();
    capture.attach(child);
    this.attachJobStreams(job);

    try {
      await this.awaitSpawn(child, validatedHooks.signal);
    } catch (err) {
      const aborted = Boolean((err as { aborted?: boolean }).aborted);
      await this.abandonStart(job);
      if (this.shuttingDown) {
        throw new RuntimeError('shutting_down', 'start cancelled by runtime shutdown', { pgid: job.record.pgid });
      }
      if (aborted) throw new RuntimeError('aborted', 'start aborted before acknowledgement', { pgid: job.record.pgid });
      throw new RuntimeError('spawn_failed', `spawn failed: ${(err as Error).message}`, { jobId: req.id });
    }

    if (this.shuttingDown) {
      await this.abandonStart(job);
      throw new RuntimeError('shutting_down', 'start cancelled by runtime shutdown', { pgid: job.record.pgid });
    }
    if (record.pid) {
      const stat = readStat(record.pid);
      if (stat) {
        job.tokens.set(stat.pid, stat.startTime);
        job.leaderToken = `${stat.pid}:${stat.startTime}`;
      }
    }
    const armed = this.watchdog?.update(this.watchdogEntries()) ?? false;
    record.crashCleanup = armed && this.watchdog?.status === 'armed' ? 'armed' : 'unavailable';

    if (validatedHooks.signal?.aborted) {
      await this.abandonStart(job);
      throw new RuntimeError('aborted', 'start aborted before acknowledgement', { pgid: job.record.pgid });
    }
    if (this.shuttingDown) {
      await this.abandonStart(job);
      throw new RuntimeError('shutting_down', 'start cancelled by runtime shutdown', { pgid: job.record.pgid });
    }

    record.acceptedAt = Date.now();
    record.deadlineAt = req.timeoutMs !== undefined ? record.acceptedAt + req.timeoutMs : null;
    record.state = 'running';
    try {
      writeMetaAtomic(paths, record);
    } catch (err) {
      await this.abandonStart(job);
      throw new RuntimeError('prelaunch_fs', `cannot record accepted metadata: ${(err as Error).message}`, {
        jobId: req.id,
      });
    }
    job.accepted = true;

    if (req.timeoutMs !== undefined) {
      job.deadlineAt = record.deadlineAt;
      job.timeoutTimer = setTimeout(() => {
        if (job.terminal) return;
        job.pendingCause = job.pendingCause === 'stop' ? 'stop' : 'timeout';
        void this.finalize(job, 'timeout');
      }, req.timeoutMs);
      job.timeoutTimer.unref?.();
    }

    this.updateWatchdog();
    job.resolveStartup();
    this.flushEarlyEvents(job);
    if (job.leaderExit) void this.finalize(job);
    return cloneRecord(record);
  }

  private getCleanup(job: InternalJob, force = false): Promise<CleanupEvidence> {
    if (!force && job.cleanupResult && cleanupIsClean(job.cleanupResult)) {
      return Promise.resolve(job.cleanupResult);
    }
    if (!force && job.cleanupPromise) return job.cleanupPromise;
    const pgid = job.record.pgid;
    if (!pgid) {
      const evidence: CleanupEvidence = { status: 'not_needed', ms: 0, membersAtStart: 0, membersLeft: 0 };
      job.cleanupResult = evidence;
      job.record.cleanup = evidence;
      return Promise.resolve(evidence);
    }
    const promise = cleanupGroup({
      pgid,
      graceMs: this.options.stopGraceMs,
      killWaitMs: this.options.killWaitMs,
      identity: { markerVar: MARKER_ENV, markerValue: job.marker, tokens: job.tokens },
    }).then((evidence) => {
      job.record.control = evidence.status === 'unknown'
        ? { available: false, reason: 'Process group could not be verified; restore procfs access and retry stop' }
        : { available: true };
      job.cleanupResult = evidence;
      job.record.cleanup = evidence;
      return evidence;
    });
    job.cleanupPromise = promise;
    return promise.finally(() => {
      if (job.cleanupPromise === promise) job.cleanupPromise = undefined;
    });
  }

  private async waitForStreams(job: InternalJob): Promise<void> {
    let ended = false;
    try {
      ended = await withTimeout(job.capture.ended.then(() => true), this.options.drainIdleMs, () => false);
    } catch {
      ended = false;
    }
    job.streamsEnded = ended;
    if (!ended) {
      job.capture.noteExternalDiagnostic('pipe', 'drain_timeout', 0);
      job.capture.destroyStreams();
      job.capture.close();
    }
    job.record.capture = job.capture.health();
  }

  private flushMatcher(job: InternalJob): void {
    if (!job.matcher) return;
    for (const stream of ['stdout', 'stderr'] as const) {
      try {
        for (const report of job.matcher.end(stream)) this.reportMatch(job, report);
      } catch {
        this.noteMatcherFailure(job);
      }
    }
  }

  private async waitForLeaderExit(job: InternalJob): Promise<LeaderExit | null> {
    if (job.leaderExit) return job.leaderExit;
    return withTimeout(job.exitPromise, this.options.killWaitMs, () => null);
  }

  private async runFinalize(job: InternalJob, requested?: FinalCause): Promise<JobRecord> {
    if (job.timeoutTimer) {
      clearTimeout(job.timeoutTimer);
      job.timeoutTimer = undefined;
    }

    let cause: FinalCause;
    if (requested === 'stop') cause = 'stop';
    else if (requested === 'timeout') cause = job.pendingCause === 'stop' ? 'stop' : 'timeout';
    else cause = job.pendingCause ?? 'natural';
    if (job.pendingCause === 'stop') cause = 'stop';
    if (
      cause === 'natural' &&
      job.deadlineAt !== null &&
      job.exitAt !== null &&
      job.exitAt >= job.deadlineAt
    ) {
      cause = 'timeout'; // deadline evidence wins over a coincident natural exit
    }

    const cleanup = await this.getCleanup(job);
    job.record.cleanup = cleanup;
    await this.waitForStreams(job);
    this.flushMatcher(job);
    job.capture.close();
    job.record.capture = job.capture.health();

    const exit = await this.waitForLeaderExit(job);
    job.record.exitCode = exit?.code ?? null;
    job.record.signal = exit?.signal ?? null;

    // An explicit stop can arrive while cleanup/drain is in progress; it still
    // owns the cause. A timeout never overwrites an explicit stop.
    if (job.pendingCause === 'stop') cause = 'stop';
    else if (job.pendingCause === 'timeout' && cause === 'natural') cause = 'timeout';
    job.cause = cause;
    job.record.cause = cause;

    job.record.endedAt = Date.now();
    if (!cleanupIsClean(cleanup) && cause !== 'natural') {
      job.record.state = 'unknown';
    } else if (cause === 'stop') {
      job.record.state = 'stopped';
    } else if (cause === 'timeout') {
      job.record.state = 'timed_out';
    } else {
      job.record.state = !exit ? 'unknown' :
        exit.code === 0 && exit.signal === null ? 'succeeded' : 'failed';
    }

    this.persistMeta(job);
    job.record.capture = job.capture.health();
    this.emitEvent(job, { kind: 'terminal' });
    job.terminal = true;
    this.updateWatchdog();
    this.safeCall(job, () => job.hooks.onTerminal?.(cloneRecord(job.record)));
    return cloneRecord(job.record);
  }

  private finalize(job: InternalJob, requested?: FinalCause): Promise<JobRecord> {
    if (job.finalizePromise) return job.finalizePromise;
    job.finalizePromise = this.runFinalize(job, requested).catch((err) => this.finalizeCrashed(job, err));
    return job.finalizePromise;
  }

  private finalizeCrashed(job: InternalJob, err: unknown): JobRecord {
    if (job.terminal) return cloneRecord(job.record);
    try {
      job.capture.destroyStreams();
      job.capture.close();
    } catch {}
    job.capture.noteExternalDiagnostic('terminal', 'terminal_error', 0);
    job.record.capture = job.capture.health();
    job.record.state = 'unknown';
    job.record.cause = job.cause;
    job.record.endedAt = Date.now();
    job.record.exitCode = job.leaderExit?.code ?? null;
    job.record.signal = job.leaderExit?.signal ?? null;
    try {
      writeMetaAtomic(job.paths, job.record);
    } catch {
      // Visible through capture diagnostics and the terminal event below.
    }
    this.emitEvent(job, { kind: 'diagnostic', code: 'terminal_error' });
    this.emitEvent(job, { kind: 'terminal' });
    job.terminal = true;
    this.updateWatchdog();
    this.safeCall(job, () => job.hooks.onTerminal?.(cloneRecord(job.record)));
    void err;
    return cloneRecord(job.record);
  }

  async inspect(id?: string, options?: InspectOptions): Promise<InspectedJob[]> {
    const opts = validateInspectOptions(options);
    if (id !== undefined) {
      if (typeof id !== 'string') return [];
      const job = this.records.get(id);
      if (!job || !job.accepted) return [];
      const inspected: InspectedJob = cloneRecord(job.record);
      // Byte counts/diagnostics can advance after the last metadata write.
      inspected.capture = job.capture.health();
      if (opts.tailLines > 0) {
        const streams: Stream[] = opts.stream === 'both' ? ['stdout', 'stderr'] : [opts.stream];
        const budget = Math.max(1, Math.floor(opts.maxBytes / streams.length));
        const preview: { stdout?: string; stderr?: string; truncated: boolean } = { truncated: false };
        for (const stream of streams) {
          const result = readPreview(job.paths[stream], opts.tailLines, budget);
          preview[stream] = result.text;
          if (result.truncated) preview.truncated = true;
        }
        inspected.preview = preview;
      }
      return [inspected];
    }
    const out: JobRecord[] = [];
    for (const job of this.records.values()) {
      if (!job.accepted) continue;
      const record = cloneRecord(job.record);
      record.capture = job.capture.health();
      out.push(record);
    }
    const live = out.filter((r) => r.state === 'starting' || r.state === 'running' || !cleanupIsClean(r.cleanup));
    const recent = out.filter((r) => !live.includes(r)).slice(-16);
    return [...live, ...recent];
  }

  async stop(id: string): Promise<JobRecord> {
    if (typeof id !== 'string') throw new RuntimeError('unknown_job', 'unknown job id');
    const job = this.records.get(id);
    if (!job || !job.accepted) throw new RuntimeError('unknown_job', `unknown job id ${JSON.stringify(id)}`);
    if (job.terminal) {
      if (cleanupIsClean(job.record.cleanup)) return cloneRecord(job.record);
      const evidence = await this.getCleanup(job, true);
      if (cleanupIsClean(evidence) && job.record.state === 'unknown') {
        job.record.state = 'stopped';
        job.record.cause = 'stop';
        job.record.endedAt = Date.now();
        job.record.exitCode = job.leaderExit?.code ?? null;
        job.record.signal = job.leaderExit?.signal ?? null;
        this.safeCall(job, () => job.hooks.onTerminal?.(cloneRecord(job.record)));
      }
      job.record.cleanup = evidence;
      this.persistMeta(job);
      this.updateWatchdog();
      return cloneRecord(job.record);
    }
    job.pendingCause = 'stop';
    return this.finalize(job, 'stop');
  }

  async shutdown(): Promise<{ ms: number; jobs: Array<{ id: string; cleanup: CleanupStatus }> }> {
    if (this.shutdownPromise) return this.shutdownPromise;
    this.shuttingDown = true;
    this.callbacksClosed = true;
    clearInterval(this.storageTimer);
    this.shutdownPromise = this.runShutdown();
    return this.shutdownPromise;
  }

  private async runShutdown(): Promise<{ ms: number; jobs: Array<{ id: string; cleanup: CleanupStatus }> }> {
    const started = Date.now();
    const live: InternalJob[] = [];
    const startups: InternalJob[] = [];
    for (const job of this.records.values()) {
      if (job.terminal) continue;
      if (job.accepted) live.push(job);
      else startups.push(job);
    }
    for (const job of live) job.pendingCause = 'stop';
    // Cancel pre-acknowledgement startups and stop accepted jobs in parallel.
    // start() also rechecks shuttingDown after every await, so whichever path
    // wins, no startup can accept after this fence.
    const tasks: Array<Promise<unknown>> = live.map((job) => this.finalize(job, 'stop'));
    for (const job of startups) tasks.push(this.abandonStart(job));
    const budget = Math.max(
      MIN_SHUTDOWN_BUDGET_MS,
      this.options.stopGraceMs + this.options.killWaitMs + this.options.drainIdleMs + 350,
    );
    await withTimeout(Promise.allSettled(tasks).then(() => true), budget, () => false);
    const ms = Date.now() - started;
    const jobs = live.map((job) => ({ id: job.record.id, cleanup: job.record.cleanup.status }));
    this.updateWatchdog();
    this.watchdog?.close();
    return { ms, jobs };
  }
}

/** Create one runtime-scoped process manager. No module-load filesystem work. */
export function createProcessManager(options: ManagerOptions): ProcessManager {
  return new RuntimeManager(options);
}

// Keep the private default constants visible to documentation/tests without
// widening the public types.
export const RUNTIME_LIMITS = {
  maxLiveJobs: MAX_LIVE_JOBS,
  maxRecords: MAX_RECORDS,
  previewMaxBytes: PREVIEW_MAX_BYTES,
  logFileMode: LOG_FILE_MODE,
  stopGraceMs: DEFAULT_STOP_GRACE_MS,
  killWaitMs: DEFAULT_KILL_WAIT_MS,
  drainIdleMs: DEFAULT_DRAIN_IDLE_MS,
  markerEnv: MARKER_ENV,
} as const;

export { cleanupIsClean as isCleanupEstablished };
