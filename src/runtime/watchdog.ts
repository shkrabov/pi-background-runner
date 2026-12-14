/**
 * Optional shared shell watchdog for host-crash cleanup.
 *
 * One Bash helper per runtime, shared across jobs. It holds
 * a single pipe; EOF means the owning Node process died (SIGKILL, OOM, or an
 * uncaught-exception exit that skips session_shutdown). It reads a small
 * atomically replaced registry and kills only verified groups.
 *
 * The watchdog is not a daemon adoption mechanism and does not cover watchdog
 * death, a stale registry, daemonized children, or a host that cannot run
 * Bash, Node or procfs. Those cases are reported as `crash_cleanup: "unavailable"` (or an
 * honest registry/stale limitation in the runtime docs).
 */
import fs from 'node:fs';
import path from 'node:path';
import { spawn, type ChildProcess } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { hasProc } from './proc.ts';
import { LOG_FILE_MODE, RUNTIME_DIR_MODE } from './files.ts';

export interface WatchdogEntry {
  pgid: number;
  marker: string;
  /** `pid:starttime` evidence for the session leader, if it was readable. */
  token?: string;
}

export type WatchdogStatus = 'armed' | 'unavailable';

export interface Watchdog {
  readonly status: WatchdogStatus;
  readonly reason?: string;
  update(entries: readonly WatchdogEntry[]): boolean;
  close(): void;
}

function findOnPath(name: string): string | null {
  const pathValue = process.env.PATH ?? '';
  for (const dir of pathValue.split(path.delimiter)) {
    if (!dir) continue;
    const candidate = path.join(dir, name);
    try {
      fs.accessSync(candidate, fs.constants.X_OK);
      return candidate;
    } catch {}
  }
  return null;
}

export interface WatchdogOptions {
  enabled: boolean;
  runtimeDir: string;
}

class DisabledWatchdog implements Watchdog {
  readonly status = 'unavailable' as const;
  readonly reason = 'disabled by option';
  update(): boolean {
    return false;
  }
  close(): void {}
}

class ShellWatchdog implements Watchdog {
  status: WatchdogStatus = 'unavailable';
  reason?: string;
  private child?: ChildProcess;
  private readonly registryPath: string;
  private readonly reportPath: string;
  private readonly scriptPath: string;
  private closed = false;

  constructor(runtimeDir: string) {
    this.registryPath = path.join(runtimeDir, 'watchdog.registry');
    this.reportPath = path.join(runtimeDir, 'watchdog-report.log');
    this.scriptPath = fileURLToPath(new URL('./watchdog.sh', import.meta.url));
  }

  arm(): void {
    if (!hasProc()) {
      this.reason = '/proc is unavailable';
      return;
    }
    if (!fs.existsSync('/bin/bash')) {
      this.reason = '/bin/bash is unavailable';
      return;
    }
    if (!findOnPath('cat')) {
      this.reason = 'cat is unavailable';
      return;
    }
    try {
      fs.accessSync(this.scriptPath, fs.constants.R_OK);
      fs.accessSync(path.join(path.dirname(this.scriptPath), 'watchdog-cleanup.mjs'), fs.constants.R_OK);
    } catch {
      this.reason = 'watchdog helper script is missing';
      return;
    }
    try {
      fs.mkdirSync(path.dirname(this.registryPath), { recursive: true, mode: RUNTIME_DIR_MODE });
      this.writeRegistry([]);
    } catch (err) {
      this.reason = `watchdog registry is not writable: ${(err as Error).message}`;
      return;
    }
    let child: ChildProcess;
    try {
      child = spawn('/bin/bash', [this.scriptPath, this.registryPath, this.reportPath, process.execPath], {
        detached: true,
        stdio: ['pipe', 'ignore', 'ignore'],
        env: { PATH: process.env.PATH },
        windowsHide: true,
      });
    } catch (err) {
      this.reason = `watchdog spawn failed: ${(err as Error).message}`;
      return;
    }
    child.on('error', (err) => {
      this.status = 'unavailable';
      this.reason = `watchdog error: ${err.message}`;
    });
    // Do not keep the host alive merely for crash cleanup.
    child.unref();
    (child.stdin as unknown as { unref?: () => void } | null)?.unref?.();
    this.child = child;
    this.status = 'armed';
  }

  update(entries: readonly WatchdogEntry[]): boolean {
    if (this.status !== 'armed') return false;
    try {
      this.writeRegistry(entries);
      return true;
    } catch (err) {
      // A registry that cannot reflect the current state must not be advertised
      // as crash coverage for the jobs it omits.
      this.status = 'unavailable';
      this.reason = `watchdog registry write failed: ${(err as Error).message}`;
      return false;
    }
  }

  private writeRegistry(entries: readonly WatchdogEntry[]): void {
    const lines = entries
      .filter((e) => Number.isInteger(e.pgid) && e.pgid > 0)
      .map((e) => `${e.pgid}|${e.marker}|${e.token ?? ''}`)
      .join('\n');
    const body = lines.length > 0 ? `${lines}\n` : '';
    const tmp = `${this.registryPath}.${process.pid}.${randomBytes(4).toString('hex')}.tmp`;
    let fd: number | undefined;
    try {
      fd = fs.openSync(tmp, 'wx', LOG_FILE_MODE);
      try {
        fs.fchmodSync(fd, LOG_FILE_MODE);
      } catch {}
      const buf = Buffer.from(body, 'utf8');
      let off = 0;
      while (off < buf.length) {
        const n = fs.writeSync(fd, buf, off, buf.length - off);
        if (n <= 0) throw new Error('short write while replacing watchdog registry');
        off += n;
      }
      fs.closeSync(fd);
      fd = undefined;
      fs.renameSync(tmp, this.registryPath);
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

  close(): void {
    if (this.closed) return;
    this.closed = true;
    if (!this.child) return;
    try {
      this.child.stdin?.end();
    } catch {}
    try {
      this.child.stdin?.destroy();
    } catch {}
    // Leave the helper unref'd so it cannot hold the host open. It kills any
    // still-registered groups (for example jobs whose cleanup stayed incomplete)
    // and exits on its own.
    this.child = undefined;
    this.status = 'unavailable';
  }
}

export function createWatchdog(options: WatchdogOptions): Watchdog {
  if (!options.enabled) return new DisabledWatchdog();
  const watchdog = new ShellWatchdog(options.runtimeDir);
  watchdog.arm();
  return watchdog;
}
