/**
 * Full raw log capture through pipes.
 *
 * The disk file is the source of truth and is written from byte zero. A pipe is
 * used instead of inherited file descriptors because only the parent-side write
 * can observe ENOSPC/EFBIG/EDQUOT/EIO. On a write failure the stream switches to
 * discard-drain: the workload keeps running (a capture problem must not stall or
 * kill a healthy server), the diagnostic is recorded with the byte offset where
 * capture stopped, and the record says `capture: incomplete`.
 */
import fs from 'node:fs';
import type { ChildProcess } from 'node:child_process';
import type { CaptureStatus, JobRecord, Stream } from './types.ts';
import { LOG_FILE_MODE } from './files.ts';

export interface CaptureDiagnostic {
  stream: string;
  code: string;
  atOffset: number;
  at: number;
}

type CaptureRecord = JobRecord['capture'];

const STREAMS: readonly Stream[] = ['stdout', 'stderr'];

export interface PipeCaptureOptions {
  paths: Record<Stream, string>;
  onStorageChange?: (reason?: string) => void;
  onDiagnostic?: (diagnostic: CaptureDiagnostic) => void;
}

export class PipeCapture {
  readonly transport = 'pipe' as const;
  readonly paths: Record<Stream, string>;
  private readonly onDiagnostic: (diagnostic: CaptureDiagnostic) => void;
  private fds: Partial<Record<Stream, number>> = {};
  private failed: Record<Stream, boolean> = { stdout: false, stderr: false };
  private bytes: Record<Stream, number> = { stdout: 0, stderr: 0 };
  private discarded: Record<Stream, number> = { stdout: 0, stderr: 0 };
  private diagnostics: CaptureDiagnostic[] = [];
  private degraded = false;
  private pressure?: string;
  private paused?: string;
  private retrySpaceError = false;
  private readonly onStorageChange?: (reason?: string) => void;
  private closed = false;
  private endedPromise: Promise<void> = Promise.resolve();
  private streams: Array<{ stream: NodeJS.ReadableStream; listener: (chunk: Buffer) => void; end: () => void; error: (err: Error) => void }> = [];

  constructor(options: PipeCaptureOptions) {
    this.paths = options.paths;
    this.onStorageChange = options.onStorageChange;
    this.onDiagnostic = options.onDiagnostic ?? (() => {});
  }

  /** Open both log files before spawn. Throws so prelaunch failure starts nothing. */
  open(): this {
    for (const name of STREAMS) {
      const fd = fs.openSync(this.paths[name], 'w', LOG_FILE_MODE);
      try {
        const stat = fs.fstatSync(fd);
        if (stat.isFile()) {
          try {
            fs.fchmodSync(fd, LOG_FILE_MODE);
          } catch {}
        }
      } catch {}
      this.fds[name] = fd;
    }
    return this;
  }

  get ended(): Promise<void> {
    return this.endedPromise;
  }

  /** Attach to a spawned child and drain until both streams end. */
  attach(child: ChildProcess): this {
    let pending = STREAMS.length;
    let resolveEnded: () => void = () => {};
    this.endedPromise = new Promise<void>((resolve) => {
      resolveEnded = resolve;
    });
    const done = (): void => {
      pending -= 1;
      if (pending === 0) resolveEnded();
    };
    for (const stream of STREAMS) {
      const readable = stream === 'stdout' ? child.stdout : child.stderr;
      if (!readable) {
        done();
        continue;
      }
      const listener = (chunk: Buffer): void => this.write(stream, chunk);
      const end = (): void => done();
      const error = (err: Error): void => {
        this.diagnose(stream, (err as NodeJS.ErrnoException).code ?? 'ESTREAM', this.bytes[stream]);
        done();
      };
      readable.on('data', listener);
      readable.once('end', end);
      readable.once('error', error);
      this.streams.push({ stream: readable, listener, end, error });
    }
    return this;
  }

  setPressure(reason?: string): void {
    if (this.closed) return;
    this.pressure = reason;
    if (!reason && this.paused && !this.retrySpaceError) this.resume();
  }

  private skip(stream: Stream, length: number, reason: string): void {
    this.discarded[stream] += length;
    if (this.paused) return;
    this.paused = reason;
    if (!this.diagnostics.some(d => d.code === 'LOG_GAP')) {
      this.noteExternalDiagnostic(stream, 'LOG_GAP', this.bytes[stream]);
    }
    this.onStorageChange?.(reason);
  }

  private resume(): void {
    this.paused = undefined;
    this.retrySpaceError = false;
    this.onStorageChange?.();
  }

  private write(stream: Stream, chunk: Buffer): void {
    if (this.closed) return;
    if (this.failed[stream]) {
      this.discarded[stream] += chunk.length;
      return;
    }
    if (this.pressure) return this.skip(stream, chunk.length, this.pressure);
    const fd = this.fds[stream];
    if (fd === undefined) {
      this.discarded[stream] += chunk.length;
      return;
    }
    let off = 0;
    while (off < chunk.length) {
      try {
        const n = fs.writeSync(fd, chunk, off, chunk.length - off);
        if (n <= 0) throw Object.assign(new Error('short write'), { code: 'SHORT_WRITE' });
        off += n;
        this.bytes[stream] += n;
        if (this.paused) this.resume();
      } catch (err) {
        const code = (err as NodeJS.ErrnoException).code ?? 'EIO';
        if (this.onStorageChange && (code === 'ENOSPC' || code === 'EDQUOT')) {
          this.pressure = code;
          this.retrySpaceError = true;
          return this.skip(stream, chunk.length - off, code);
        }
        this.diagnose(stream, code, this.bytes[stream]);
        this.failed[stream] = true;
        this.discarded[stream] += chunk.length - off;
        return;
      }
    }
  }

  private diagnose(stream: Stream, code: string, atOffset: number): void {
    if (this.failed[stream] && this.diagnostics.some((d) => d.stream === stream)) return;
    this.degraded = true;
    this.failed[stream] = true;
    const diagnostic: CaptureDiagnostic = { stream, code, atOffset, at: Date.now() };
    this.diagnostics.push(diagnostic);
    try {
      this.onDiagnostic(diagnostic);
    } catch {
      // The manager's callback is individually guarded; never let capture throw.
    }
  }

  /** Add a manager-level persistence diagnostic to the same visible health record. */
  noteExternalDiagnostic(stream: string, code: string, atOffset = 0): void {
    this.degraded = true;
    this.diagnostics.push({ stream, code, atOffset, at: Date.now() });
  }

  health(): CaptureRecord {
    const status: CaptureStatus = this.degraded ? 'incomplete' : 'complete';
    return {
      transport: 'pipe',
      status,
      ...(this.paused ? { paused: this.paused } : {}),
      bytes: { ...this.bytes },
      discarded: { ...this.discarded },
      diagnostics: this.diagnostics.map((d) => ({ ...d })),
    };
  }

  /** Stop writing and release descriptors. Does not delete the logs. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const name of STREAMS) {
      const fd = this.fds[name];
      if (fd !== undefined) {
        try {
          fs.closeSync(fd);
        } catch {}
        delete this.fds[name];
      }
    }
  }

  /** Give up on a stream that never reached EOF (for example an escaped writer). */
  destroyStreams(): void {
    for (const item of this.streams) {
      try {
        item.stream.removeListener('data', item.listener);
        item.stream.removeListener('end', item.end);
        item.stream.removeListener('error', item.error);
        (item.stream as unknown as { destroy?: () => void }).destroy?.();
      } catch {}
    }
    this.streams = [];
  }
}
