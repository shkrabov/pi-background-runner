/** Shared helpers for runtime tests. Not collected by the test runner. */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { JobEvent, JobRecord, ManagerOptions, ProcessManager, StartHooks } from '../src/runtime/types.ts';
import { createProcessManager } from '../src/runtime/manager.ts';

export interface Harness {
  root: string;
  runtimeDir: string;
  manager: ProcessManager;
  jobDir(id: string): string;
  dispose(): Promise<void>;
}

export function createHarness(overrides: Partial<ManagerOptions> = {}): Harness {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'pi-runtime-test-'));
  const runtimeDir = path.join(root, 'runtime');
  fs.mkdirSync(runtimeDir, { mode: 0o700 });
  fs.chmodSync(runtimeDir, 0o700);
  const manager = createProcessManager({
    sessionId: 'sess-test',
    runtimeId: 'rt-test',
    runtimeDir,
    watchdog: false,
    stopGraceMs: 250,
    killWaitMs: 250,
    drainIdleMs: 100,
    ...overrides,
  });
  return {
    root,
    runtimeDir,
    manager,
    jobDir(id: string): string {
      const dir = path.join(runtimeDir, id);
      fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
      fs.chmodSync(dir, 0o700);
      return dir;
    },
    async dispose(): Promise<void> {
      try {
        await manager.shutdown();
      } catch {}
      fs.rmSync(root, { recursive: true, force: true });
    },
  };
}

export interface HookCapture {
  events: JobEvent[];
  terminals: JobRecord[];
  hooks(signal?: AbortSignal): StartHooks;
  waitTerminal(timeoutMs?: number): Promise<JobRecord>;
  waitEvent(predicate: (event: JobEvent) => boolean, timeoutMs?: number): Promise<JobEvent>;
}

export const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

export async function waitFor<T>(
  fn: () => T | Promise<T> | undefined | false | null,
  timeoutMs = 5000,
  label = 'condition',
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await fn();
    if (value) return value;
    if (Date.now() >= deadline) throw new Error(`timed out waiting for ${label}`);
    await sleep(10);
  }
}

export function captureHooks(): HookCapture {
  const events: JobEvent[] = [];
  const terminals: JobRecord[] = [];
  const waiters: Array<{ resolve: (record: JobRecord) => void; timer: NodeJS.Timeout }> = [];

  const hooks = (signal?: AbortSignal): StartHooks => ({
    onEvent(event) {
      events.push(event);
    },
    onTerminal(record) {
      terminals.push(record);
      while (waiters.length > 0) {
        const waiter = waiters.shift()!;
        clearTimeout(waiter.timer);
        waiter.resolve(record);
      }
    },
    ...(signal ? { signal } : {}),
  });

  return {
    events,
    terminals,
    hooks,
    waitTerminal(timeoutMs = 5000): Promise<JobRecord> {
      if (terminals.length > 0) return Promise.resolve(terminals[terminals.length - 1]!);
      return new Promise<JobRecord>((resolve, reject) => {
        const timer = setTimeout(() => {
          const index = waiters.findIndex((w) => w.timer === timer);
          if (index !== -1) waiters.splice(index, 1);
          reject(new Error('timed out waiting for terminal callback'));
        }, timeoutMs);
        timer.unref?.();
        waiters.push({ resolve, timer });
      });
    },
    async waitEvent(predicate, timeoutMs = 5000): Promise<JobEvent> {
      return waitFor(() => events.find(predicate), timeoutMs, 'event');
    },
  };
}

/** Deterministic output buffer with 1..4-byte UTF-8 codepoints. */
export function makePayload(prefix: string, repeats: number, tail: string): Buffer {
  const unit = Buffer.from('ab\u042f€😀\n', 'utf8');
  const parts: Buffer[] = [Buffer.from(prefix, 'utf8')];
  for (let i = 0; i < repeats; i += 1) parts.push(unit);
  parts.push(Buffer.from(tail, 'utf8'));
  return Buffer.concat(parts);
}

export interface BigFixture {
  command: string;
  stdout: Buffer;
  stderr: Buffer;
}

/**
 * Writes two >2 MiB payloads to temp files and returns a command whose child
 * interleaves them in 7/5-byte writes, deliberately splitting multi-byte
 * codepoints across write boundaries.
 */
export function writeBigFixture(root: string): BigFixture {
  const stdout = makePayload('READY\n', 220_000, '\n--TAIL-OUT--\n');
  const stderr = makePayload('', 210_000, '\n--TAIL-ERR--\n');
  const outPath = path.join(root, 'payload-out.bin');
  const errPath = path.join(root, 'payload-err.bin');
  const fixture = path.join(root, 'emit-fixture.mjs');
  fs.writeFileSync(outPath, stdout);
  fs.writeFileSync(errPath, stderr);
  fs.writeFileSync(
    fixture,
    [
      "import fs from 'node:fs';",
      'const out = fs.readFileSync(process.argv[2]);',
      'const err = fs.readFileSync(process.argv[3]);',
      'let i = 0, j = 0;',
      'while (i < out.length || j < err.length) {',
      '  if (i < out.length) { const n = Math.min(7, out.length - i); fs.writeSync(1, out, i, n); i += n; }',
      '  if (j < err.length) { const n = Math.min(5, err.length - j); fs.writeSync(2, err, j, n); j += n; }',
      '}',
      '',
    ].join('\n'),
  );
  return {
    command: `${JSON.stringify(process.execPath)} ${JSON.stringify(fixture)} ${JSON.stringify(outPath)} ${JSON.stringify(errPath)}`,
    stdout,
    stderr,
  };
}

export function fileMode(file: string): number {
  return fs.statSync(file).mode & 0o777;
}

export function shellQuote(value: string): string {
  return `'${value.replace(/'/g, `'\\''`)}'`;
}
