/**
 * Private job files, atomic metadata, append-only events, bounded previews and
 * input validation.
 *
 * Rules implemented here (no Pi imports):
 *  - only safe opaque ids are accepted; a job directory must really live under
 *    the manager's runtime directory (realpath checked);
 *  - stdout.log/stderr.log/meta.json/events.jsonl are 0600, the runtime
 *    directory is 0700, and nothing here deletes accepted job history;
 *  - meta.json is replaced atomically (private temp file + fsync + rename);
 *  - previews read at most 16 KiB from the end of a file, never the whole log.
 */
import fs from 'node:fs';
import path from 'node:path';
import { randomBytes } from 'node:crypto';
import type { InspectOptions, JobEvent, JobRecord, StartHooks, StartRequest, Stream } from './types.ts';
import { RuntimeError } from './errors.ts';
import { decodePreview, sanitizeForDisplay, tailBytes } from './text.ts';

export const LOG_FILE_MODE = 0o600;
export const RUNTIME_DIR_MODE = 0o700;
export const PREVIEW_MAX_BYTES = 16 * 1024;
export const PREVIEW_MAX_LINES = 200;
export const MAX_LITERAL_BYTES = 256;
export const MAX_PATTERNS = 8;
export const MIN_COOLDOWN_MS = 1000;
export const DEFAULT_COOLDOWN_MS = 10_000;
export const MAX_LABEL_BYTES = 256;

const SAFE_SEGMENT = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const START_KEYS = new Set(['id', 'command', 'cwd', 'label', 'timeoutMs', 'patterns', 'repeat', 'cooldownMs', 'jobDir']);
const HOOK_KEYS = new Set(['onEvent', 'onTerminal', 'signal']);
const INSPECT_KEYS = new Set(['tailLines', 'stream', 'maxBytes']);

export interface JobPaths {
  dir: string;
  meta: string;
  stdout: string;
  stderr: string;
  events: string;
}

export interface ValidatedStart {
  id: string;
  command: string;
  cwd: string;
  label?: string;
  timeoutMs?: number;
  patterns: string[];
  repeat: boolean;
  cooldownMs: number;
  jobDir: string;
}

function invalid(field: string, reason: string): RuntimeError {
  return new RuntimeError('invalid_request', `${field}: ${reason}`, { field });
}

function assertKnownKeys(value: object, allowed: ReadonlySet<string>, field: string): void {
  for (const key of Object.keys(value)) {
    if (!allowed.has(key)) throw invalid(field, `unknown property ${JSON.stringify(key)}`);
  }
}

export function assertSafeId(value: unknown, field: string): string {
  if (typeof value !== 'string') throw invalid(field, 'must be a string');
  if (!SAFE_SEGMENT.test(value)) {
    throw invalid(field, 'must be an opaque id matching [A-Za-z0-9][A-Za-z0-9._:-]{0,127}');
  }
  return value;
}

function assertFiniteNumber(value: unknown, field: string, min: number, max: number, integer = false): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) throw invalid(field, 'must be a finite number');
  if (integer && !Number.isInteger(value)) throw invalid(field, 'must be an integer');
  if (value < min || value > max) throw invalid(field, `must be between ${min} and ${max}`);
  return value;
}

function validatePatterns(value: unknown): string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw invalid('patterns', 'must be an array of strings');
  if (value.length > MAX_PATTERNS) throw invalid('patterns', `at most ${MAX_PATTERNS} literals`);
  const out: string[] = [];
  for (const item of value) {
    if (typeof item !== 'string') throw invalid('patterns', 'every literal must be a string');
    if (item.length === 0) throw invalid('patterns', 'empty literal is not allowed');
    if (item.includes('\0')) throw invalid('patterns', 'literal must not contain NUL');
    if (Buffer.byteLength(item, 'utf8') > MAX_LITERAL_BYTES) {
      throw invalid('patterns', `literal must be at most ${MAX_LITERAL_BYTES} UTF-8 bytes`);
    }
    out.push(item);
  }
  return out;
}

export function ensureRuntimeDir(runtimeDir: string): string {
  try {
    fs.mkdirSync(runtimeDir, { recursive: true, mode: RUNTIME_DIR_MODE });
    fs.chmodSync(runtimeDir, RUNTIME_DIR_MODE);
    const real = fs.realpathSync(runtimeDir);
    const stat = fs.statSync(real);
    if (!stat.isDirectory()) throw new Error('not a directory');
    return real;
  } catch (err) {
    throw new RuntimeError('prelaunch_fs', `runtime directory is not usable: ${(err as Error).message}`, {
      path: runtimeDir,
    });
  }
}

function validateJobDir(jobDir: unknown, realRuntimeDir: string): string {
  if (typeof jobDir !== 'string' || jobDir.length === 0) throw invalid('jobDir', 'must be a non-empty path');
  if (jobDir.includes('\0')) throw invalid('jobDir', 'must not contain NUL');
  const resolved = path.resolve(jobDir);
  if (!path.isAbsolute(resolved)) throw invalid('jobDir', 'must be absolute');
  let real: string;
  try {
    const lst = fs.lstatSync(resolved);
    if (lst.isSymbolicLink()) throw new Error('job directory must not be a symbolic link');
    if (!lst.isDirectory()) throw new Error('job directory must be a directory');
    real = fs.realpathSync(resolved);
    const stat = fs.statSync(real);
    if (!stat.isDirectory()) throw new Error('job directory must be a directory');
    fs.accessSync(real, fs.constants.W_OK | fs.constants.X_OK);
    fs.chmodSync(real, RUNTIME_DIR_MODE);
  } catch (err) {
    throw new RuntimeError('prelaunch_fs', `job directory is not usable: ${(err as Error).message}`, {
      path: resolved,
    });
  }
  if (!real.startsWith(realRuntimeDir + path.sep)) {
    throw invalid('jobDir', 'must be a private subdirectory of the runtime directory');
  }
  return real;
}

function validateCwd(cwd: unknown): string {
  if (typeof cwd !== 'string' || cwd.length === 0) throw invalid('cwd', 'must be a non-empty path');
  if (cwd.includes('\0')) throw invalid('cwd', 'must not contain NUL');
  const resolved = path.isAbsolute(cwd) ? path.resolve(cwd) : path.resolve(process.cwd(), cwd);
  let stat: fs.Stats;
  try {
    stat = fs.statSync(resolved);
    if (!stat.isDirectory()) throw new Error('not a directory');
    fs.accessSync(resolved, fs.constants.R_OK | fs.constants.X_OK);
  } catch (err) {
    throw new RuntimeError('prelaunch_fs', `cwd is not usable: ${(err as Error).message}`, { path: resolved });
  }
  return resolved;
}

/**
 * Validate every start input before any filesystem state or process is created.
 * The manager calls ensureRuntimeDir() itself before this (jobDir containment
 * needs the real runtime path).
 */
export function validateStart(request: StartRequest, realRuntimeDir: string): ValidatedStart {
  if (!request || typeof request !== 'object' || Array.isArray(request)) {
    throw invalid('request', 'must be an object');
  }
  assertKnownKeys(request, START_KEYS, 'request');

  const id = assertSafeId(request.id, 'id');

  if (typeof request.command !== 'string') throw invalid('command', 'must be a string');
  if (request.command.length === 0) throw invalid('command', 'must not be empty');
  if (request.command.includes('\0')) throw invalid('command', 'must not contain NUL');

  const cwd = validateCwd(request.cwd);

  let label: string | undefined;
  if (request.label !== undefined) {
    if (typeof request.label !== 'string') throw invalid('label', 'must be a string');
    if (request.label.length > 0) {
      if (Buffer.byteLength(request.label, 'utf8') > MAX_LABEL_BYTES) {
        throw invalid('label', `must be at most ${MAX_LABEL_BYTES} UTF-8 bytes`);
      }
      label = request.label;
    }
  }

  let timeoutMs: number | undefined;
  if (request.timeoutMs !== undefined) {
    timeoutMs = assertFiniteNumber(request.timeoutMs, 'timeoutMs', 1, 2_147_483_647, true);
  }

  const patterns = validatePatterns(request.patterns);

  let repeat = false;
  if (request.repeat !== undefined) {
    if (typeof request.repeat !== 'boolean') throw invalid('repeat', 'must be a boolean');
    repeat = request.repeat;
  }

  let cooldownMs = DEFAULT_COOLDOWN_MS;
  if (request.cooldownMs !== undefined) {
    cooldownMs = assertFiniteNumber(request.cooldownMs, 'cooldownMs', MIN_COOLDOWN_MS, 2_147_483_647, true);
  }

  const jobDir = validateJobDir(request.jobDir, realRuntimeDir);

  const out: ValidatedStart = { id, command: request.command, cwd, patterns, repeat, cooldownMs, jobDir };
  if (label !== undefined) out.label = label;
  if (timeoutMs !== undefined) out.timeoutMs = timeoutMs;
  return out;
}

export function validateHooks(hooks: StartHooks): StartHooks {
  if (!hooks || typeof hooks !== 'object') throw invalid('hooks', 'must be an object');
  assertKnownKeys(hooks, HOOK_KEYS, 'hooks');
  if (typeof hooks.onEvent !== 'function') throw invalid('hooks.onEvent', 'must be a function');
  if (hooks.onTerminal !== undefined && typeof hooks.onTerminal !== 'function') {
    throw invalid('hooks.onTerminal', 'must be a function');
  }
  const signal = hooks.signal;
  if (signal !== undefined) {
    if (
      !signal ||
      typeof signal !== 'object' ||
      typeof signal.aborted !== 'boolean' ||
      typeof signal.addEventListener !== 'function' ||
      typeof signal.removeEventListener !== 'function'
    ) {
      throw invalid('hooks.signal', 'must be an AbortSignal');
    }
  }
  return hooks;
}

export function validateInspectOptions(options: InspectOptions | undefined): Required<Pick<InspectOptions, 'tailLines' | 'stream' | 'maxBytes'>> {
  const bad = (field: string, reason: string): RuntimeError =>
    new RuntimeError('invalid_options', `${field}: ${reason}`, { field });
  if (options === undefined) return { tailLines: 0, stream: 'both', maxBytes: PREVIEW_MAX_BYTES };
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    throw new RuntimeError('invalid_options', 'inspect options must be an object');
  }
  for (const key of Object.keys(options)) {
    if (!INSPECT_KEYS.has(key)) throw bad('inspect options', `unknown property ${JSON.stringify(key)}`);
  }
  let tailLines = 0;
  if (options.tailLines !== undefined) {
    if (typeof options.tailLines !== 'number' || !Number.isInteger(options.tailLines) || options.tailLines < 0 || options.tailLines > PREVIEW_MAX_LINES) {
      throw bad('tailLines', `must be an integer between 0 and ${PREVIEW_MAX_LINES}`);
    }
    tailLines = options.tailLines;
  }
  let stream: Stream | 'both' = 'both';
  if (options.stream !== undefined) {
    if (options.stream !== 'stdout' && options.stream !== 'stderr' && options.stream !== 'both') {
      throw bad('stream', 'must be stdout, stderr or both');
    }
    stream = options.stream;
  }
  let maxBytes = PREVIEW_MAX_BYTES;
  if (options.maxBytes !== undefined) {
    if (typeof options.maxBytes !== 'number' || !Number.isInteger(options.maxBytes) || options.maxBytes <= 0) {
      throw bad('maxBytes', 'must be a positive integer');
    }
    maxBytes = Math.min(options.maxBytes, PREVIEW_MAX_BYTES);
  }
  return { tailLines, stream, maxBytes };
}

export function resolveJobPaths(jobDir: string): JobPaths {
  return {
    dir: jobDir,
    meta: path.join(jobDir, 'meta.json'),
    stdout: path.join(jobDir, 'stdout.log'),
    stderr: path.join(jobDir, 'stderr.log'),
    events: path.join(jobDir, 'events.jsonl'),
  };
}

function writeAll(fd: number, buf: Buffer): void {
  let off = 0;
  while (off < buf.length) {
    const n = fs.writeSync(fd, buf, off, buf.length - off);
    if (n <= 0) throw new Error('short write');
    off += n;
  }
}

export function writeMetaAtomic(paths: JobPaths, record: JobRecord): void {
  const tmp = path.join(paths.dir, `.meta-${process.pid}-${randomBytes(6).toString('hex')}.tmp`);
  let fd: number | undefined;
  try {
    fd = fs.openSync(tmp, 'wx', LOG_FILE_MODE);
    try {
      fs.fchmodSync(fd, LOG_FILE_MODE);
    } catch {
      // The mode request is best effort on exotic filesystems; the record still wins.
    }
    writeAll(fd, Buffer.from(JSON.stringify(record), 'utf8'));
    try {
      fs.fsyncSync(fd);
    } catch {
      // fsync is durability, not correctness; a failing fsync still leaves metadata.
    }
    fs.closeSync(fd);
    fd = undefined;
    fs.renameSync(tmp, paths.meta);
  } catch (err) {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {}
    }
    try {
      fs.unlinkSync(tmp);
    } catch {}
    throw err;
  }
}

export function appendEventLine(paths: JobPaths, event: JobEvent): void {
  let fd: number | undefined;
  try {
    fd = fs.openSync(paths.events, 'a', LOG_FILE_MODE);
    try {
      fs.fchmodSync(fd, LOG_FILE_MODE);
    } catch {}
    writeAll(fd, Buffer.from(JSON.stringify(event) + '\n', 'utf8'));
  } finally {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {}
    }
  }
}

/** Rejected starts remove only files this runtime created; accepted history is never deleted. */
export function removeStartArtifacts(paths: JobPaths): void {
  for (const file of [paths.meta, paths.stdout, paths.stderr, paths.events]) {
    try {
      fs.unlinkSync(file);
    } catch {}
  }
  try {
    fs.rmdirSync(paths.dir);
  } catch {}
}

export interface PreviewResult {
  text: string;
  truncated: boolean;
}

function readTailBuffer(file: string, maxBytes: number): { buf: Buffer; truncated: boolean } {
  let fd: number | undefined;
  try {
    fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
    if (!fs.fstatSync(fd).isFile()) return { buf: Buffer.alloc(0), truncated: true };
    const size = fs.fstatSync(fd).size;
    if (size === 0) return { buf: Buffer.alloc(0), truncated: false };
    const readLen = Math.min(size, maxBytes);
    const buf = Buffer.allocUnsafe(readLen);
    let off = 0;
    while (off < readLen) {
      const n = fs.readSync(fd, buf, off, readLen - off, size - readLen + off);
      if (n <= 0) break;
      off += n;
    }
    const slice = off === readLen ? buf : buf.subarray(0, off);
    return { buf: Buffer.from(slice), truncated: size > readLen };
  } catch {
    return { buf: Buffer.alloc(0), truncated: true };
  } finally {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {}
    }
  }
}

/**
 * Bounded tail preview. `maxBytes` is a hard byte budget for this stream; only
 * a prefix of a line is dropped when the budget starts mid-line.
 */
export function readPreview(file: string, tailLines: number, maxBytes: number): PreviewResult {
  if (tailLines <= 0 || maxBytes <= 0) return { text: '', truncated: false };
  const tail = readTailBuffer(file, maxBytes);
  const cut = tailBytes(tail.buf, maxBytes);
  let text = decodePreview(cut.bytes);
  let truncated = tail.truncated || cut.truncated;
  if (truncated) {
    const nl = text.indexOf('\n');
    if (nl === -1) {
      // A single long line: keep the bounded suffix as-is.
    } else {
      text = text.slice(nl + 1);
    }
  }
  if (text.endsWith('\n')) text = text.slice(0, -1);
  const lines = text.split('\n');
  if (lines.length > tailLines) {
    text = lines.slice(lines.length - tailLines).join('\n');
    truncated = true;
  }
  return { text: sanitizeForDisplay(text), truncated };
}
