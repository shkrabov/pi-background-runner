/**
 * Durable filesystem outbox for the delivery module.
 *
 * One private file per event (`ev-<sha256(eventId)>.json`) under a per-runtime
 * directory. A record contains both the immutable event and its mutable
 * evidence, so an evidence update rewrites exactly one file and never the whole
 * history. Writes are atomic: private temp file, fsync, rename, directory fsync.
 *
 * This module never deletes a record and never scans or adopts records on
 * import. Historical files are read only when the delivery module asks for
 * them, where a fresh runtime retires them instead of replaying them.
 */
import { createHash, randomBytes } from 'node:crypto';
import { appendFile, chmod, mkdir, open, readdir, readFile, rename, rm } from 'node:fs/promises';
import path from 'node:path';
import type {
  EventId,
  Evidence,
  OutboxStore,
  ProcessEvent,
} from './delivery-contract.ts';

export const OUTBOX_DIR_MODE = 0o700;
export const OUTBOX_FILE_MODE = 0o600;

const EVENT_FILE_PATTERN = /^ev-([0-9a-f]{64})\.json$/;
const SAFE_SEGMENT = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
/** Retirement reasons understood by the current delivery module. */
export const RETIRED_REASONS = [
  'branch-diverged',
  'runtime-disposed',
  'intentional-stop',
  'unwatched',
  'coalesced',
  'budget-overflow',
] as const;

/** A stored event together with its delivery evidence. */
export interface OutboxRecord {
  event: ProcessEvent;
  evidence: Evidence;
}

export interface FileOutboxOptions {
  /** Absolute per-runtime directory. Created lazily with mode 0700. */
  directory: string;
}

export interface RuntimeOutboxLocation {
  /** Persistent state root, normally resolved by the runtime from PI_CODING_AGENT_DIR. */
  stateRoot: string;
  sessionId: string;
  runtimeId: string;
}

export class OutboxError extends Error {
  readonly code: string;

  constructor(message: string, code: string) {
    super(message);
    this.code = code;
    this.name = 'OutboxError';
  }
}

export class OutboxCorruptError extends OutboxError {
  readonly file: string;

  constructor(file: string, detail: string) {
    super(`Corrupt outbox record at ${file}: ${detail}`, 'outbox-corrupt');
    this.file = file;
    this.name = 'OutboxCorruptError';
  }
}

export class OutboxMissingEventError extends OutboxError {
  readonly eventId: EventId;

  constructor(eventId: EventId) {
    super(`Outbox event ${eventId} does not exist`, 'outbox-missing-event');
    this.eventId = eventId;
    this.name = 'OutboxMissingEventError';
  }
}


/** Deterministic file name for an event id; the id itself is kept inside the JSON. */
export function eventFileName(eventId: EventId): string {
  return `ev-${createHash('sha256').update(eventId, 'utf8').digest('hex')}.json`;
}

/**
 * Validate a path segment taken from host/runtime data before using it in a
 * directory name. Rejects traversal, separators and control characters.
 */
export function safePathSegment(value: string, field: string): string {
  if (!SAFE_SEGMENT.test(value)) {
    throw new OutboxError(
      `${field} must match ${SAFE_SEGMENT.source} (no path separators or traversal)`,
      'outbox-unsafe-path',
    );
  }
  return value;
}

/**
 * `process-jobs/<session>/<runtime>/delivery`, matching the SPEC job layout.
 * The directory is not created here; the store creates it on first write.
 */
export function resolveRuntimeOutboxDir(location: RuntimeOutboxLocation): string {
  if (!path.isAbsolute(location.stateRoot)) {
    throw new OutboxError('stateRoot must be an absolute path', 'outbox-unsafe-path');
  }
  safePathSegment(location.sessionId, 'sessionId');
  safePathSegment(location.runtimeId, 'runtimeId');
  return path.join(location.stateRoot, 'process-jobs', location.sessionId, location.runtimeId, 'delivery');
}

function initialEvidence(event: ProcessEvent, now: number): Evidence {
  return { eventId: event.id, recordedAt: now, attempts: [] };
}

/**
 * Create every missing directory with 0700 and force the leaf to 0700.
 * Pre-existing parent directories are not modified beyond creation.
 */
export async function ensurePrivateDirectory(directory: string): Promise<void> {
  await mkdir(directory, { recursive: true, mode: OUTBOX_DIR_MODE });
  await chmod(directory, OUTBOX_DIR_MODE);
}

async function fsyncDirectory(directory: string): Promise<void> {
  let handle;
  try {
    handle = await open(directory, 'r');
    await handle.sync();
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    // Some filesystems do not support fsync on a directory handle. The rename
    // itself is still atomic; only crash durability is weaker on those.
    if (code !== 'EINVAL' && code !== 'ENOTSUP' && code !== 'EISDIR') throw error;
  } finally {
    await handle?.close().catch(() => undefined);
  }
}

/**
 * Atomically replace `filePath` with `contents`, mode 0600, fsynced.
 * A failed write leaves no temp file and never a partially written target.
 */
export async function atomicWritePrivateFile(filePath: string, contents: string): Promise<void> {
  const directory = path.dirname(filePath);
  await ensurePrivateDirectory(directory);
  const temporary = `${filePath}.tmp-${process.pid}-${randomBytes(6).toString('hex')}`;
  const handle = await open(temporary, 'wx', OUTBOX_FILE_MODE);
  try {
    await handle.writeFile(contents, 'utf8');
    await handle.sync();
  } catch (error) {
    await handle.close().catch(() => undefined);
    await rm(temporary, { force: true }).catch(() => undefined);
    throw error;
  }
  await handle.close();
  try {
    await rename(temporary, filePath);
  } catch (error) {
    await rm(temporary, { force: true }).catch(() => undefined);
    throw error;
  }
  await fsyncDirectory(directory);
}

function isRecordShape(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseRecord(text: string, file: string): OutboxRecord {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (error) {
    throw new OutboxCorruptError(file, (error as Error).message);
  }
  if (!isRecordShape(parsed)) throw new OutboxCorruptError(file, 'record is not an object');
  const event = parsed.event;
  const evidence = parsed.evidence;
  if (!isRecordShape(event) || typeof event.id !== 'string') {
    throw new OutboxCorruptError(file, 'missing event.id');
  }
  if (!isRecordShape(evidence) || evidence.eventId !== event.id) {
    throw new OutboxCorruptError(file, 'missing or mismatched evidence.eventId');
  }
  if (!Array.isArray(evidence.attempts)) {
    throw new OutboxCorruptError(file, 'evidence.attempts is not an array');
  }
  if (
    evidence.retired !== undefined &&
    (typeof evidence.retired !== 'string' ||
      !(RETIRED_REASONS as readonly string[]).includes(evidence.retired))
  ) {
    throw new OutboxCorruptError(file, 'unknown evidence.retired reason');
  }
  return { event: event as unknown as ProcessEvent, evidence: evidence as unknown as Evidence };
}

async function readRecord(file: string): Promise<OutboxRecord | undefined> {
  let text: string;
  try {
    text = await readFile(file, 'utf8');
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined;
    throw error;
  }
  const record = parseRecord(text, file);
  if (path.basename(file) !== eventFileName(record.event.id)) {
    throw new OutboxCorruptError(file, 'file name does not match event.id');
  }
  return record;
}

async function listRecordFiles(directory: string): Promise<string[]> {
  let names: string[];
  try {
    names = await readdir(directory);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return [];
    throw error;
  }
  return names
    .filter((name) => EVENT_FILE_PATTERN.test(name))
    .map((name) => path.join(directory, name))
    .sort();
}

function compareRecords(a: OutboxRecord, b: OutboxRecord): number {
  const byTime = a.evidence.recordedAt - b.evidence.recordedAt;
  if (byTime !== 0) return byTime;
  return a.event.id.localeCompare(b.event.id);
}

/**
 * Filesystem OutboxStore. A single store instance is expected per runtime
 * directory; callers serialize operations (the DeliveryModule does).
 */
export class FileOutboxStore implements OutboxStore {
  readonly directory: string;
  private loaded = false;
  /** Bounded-I/O regression counters; no file contents retained here. */
  readonly io = { recordReads: 0, directoryScans: 0 };
  private read(file: string): Promise<OutboxRecord | undefined> { this.io.recordReads++; return readRecord(file); }
  async retireAnchor(anchor: string): Promise<void> {
    await atomicWritePrivateFile(path.join(this.directory, 'retired', safePathSegment(anchor, 'anchor')), 'retired\n');
  }
  async isAnchorRetired(anchor: string): Promise<boolean> {
    try { await readFile(path.join(this.directory, 'retired', safePathSegment(anchor, 'anchor'))); return true; }
    catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false; throw error; }
  }
  private readonly hot = new Map<string, OutboxRecord>();
  async hasEvent(id: string): Promise<boolean> { return this.hot.has(id) || !!await this.read(path.join(this.directory, eventFileName(id))); }
  private active(record: OutboxRecord): boolean {
    return record.event.notify !== 'off' && !record.evidence.accepted && !record.evidence.retired;
  }
  private async load(): Promise<void> {
    if (this.loaded) return;
    let names: string[];
    try { names = JSON.parse(await readFile(path.join(this.directory, 'active.json'), 'utf8')); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      // One-time compatibility migration, never a per-boundary history scan.
      this.io.directoryScans++;
      names = (await listRecordFiles(this.directory)).map((file) => path.basename(file));
    }
    for (const name of names) {
      if (!EVENT_FILE_PATTERN.test(name)) throw new OutboxError('invalid active index', 'outbox-corrupt');
      const row = await this.read(path.join(this.directory, name));
      if (row && this.active(row)) this.hot.set(row.event.id, row);
    }
    this.loaded = true;
  }
  private async index(): Promise<void> {
    const active = [...this.hot.values()].filter((row) => this.active(row));
    await atomicWritePrivateFile(path.join(this.directory, 'active.json'), JSON.stringify(active.map((row) => eventFileName(row.event.id))));
    for (const [id, row] of this.hot) {
      if (this.hot.size <= active.length + 128) break;
      if (!this.active(row)) this.hot.delete(id);
    }
  }
  /** Direct per-job archive lookup; never parses unrelated event history. */
  async listJob(jobId: string, limit?: number): Promise<readonly OutboxRecord[]> {
    safePathSegment(jobId, 'jobId');
    const index = path.join(this.directory, `job-${jobId}.index`);
    let names: string;
    try {
      if (limit === undefined) names = await readFile(index, 'utf8');
      else {
        const handle = await open(index, 'r');
        try {
          const { size } = await handle.stat();
          const buffer = Buffer.alloc(Math.min(size, 73 * limit));
          const { bytesRead } = await handle.read(buffer, 0, buffer.length, size - buffer.length);
          names = buffer.subarray(0, bytesRead).toString('utf8');
        } finally { await handle.close(); }
      }
    } catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return [...this.hot.values()].filter((r) => r.event.jobId === jobId).slice(-(limit ?? Infinity)); throw error; }
    const rows: OutboxRecord[] = [];
    for (const name of new Set(names.trim().split('\n'))) {
      if (!EVENT_FILE_PATTERN.test(name)) continue;
      const row = await this.read(path.join(this.directory, name));
      if (row) rows.push(row);
    }
    return rows;
  }

  async findEvent(jobId: string, eventId: string): Promise<ProcessEvent | undefined> {
    const row = await this.read(path.join(this.directory, eventFileName(eventId)));
    return row?.event.jobId === jobId ? row.event : undefined;
  }

  constructor(directory: string) {
    this.directory = path.resolve(directory);
  }

  /** Idempotent by event id: an existing record is never overwritten. */
  async append(event: ProcessEvent): Promise<void> {
    await this.load();
    const file = path.join(this.directory, eventFileName(event.id));
    const existing = await this.read(file);
    if (existing) return;
    await this.writeRecord({ event, evidence: initialEvidence(event, Date.now()) });
    await appendFile(path.join(this.directory, `job-${safePathSegment(event.jobId, 'jobId')}.index`), eventFileName(event.id) + '\n', { mode: OUTBOX_FILE_MODE });
    await this.index();
  }

  async list(): Promise<readonly OutboxRecord[]> {
    await this.load();
    return structuredClone([...this.hot.values()].sort(compareRecords));
  }

  async updateEvidence(eventId: EventId, evidence: Evidence): Promise<void> {
    if (evidence.eventId !== eventId) {
      throw new OutboxError(
        `evidence.eventId ${evidence.eventId} does not match ${eventId}`,
        'outbox-evidence-mismatch',
      );
    }
    const file = path.join(this.directory, eventFileName(eventId));
    const existing = await this.read(file);
    if (!existing) throw new OutboxMissingEventError(eventId);
    await this.load();
    await this.writeRecord({ event: existing.event, evidence });
    await this.index();
  }

  private async writeRecord(record: OutboxRecord): Promise<void> {
    await atomicWritePrivateFile(
      path.join(this.directory, eventFileName(record.event.id)),
      `${JSON.stringify(record)}\n`,
    );
    this.hot.set(record.event.id, structuredClone(record));
  }
}

/** Factory form for callers that prefer options objects. */
export function createFileOutboxStore(options: FileOutboxOptions): FileOutboxStore {
  return new FileOutboxStore(options.directory);
}

/** Convenience wrapper: validate ids and build the per-runtime store. */
export function createRuntimeOutboxStore(location: RuntimeOutboxLocation): FileOutboxStore {
  return createFileOutboxStore({ directory: resolveRuntimeOutboxDir(location) });
}
