/**
 * Linux /proc process-group evidence and verified cleanup.
 *
 * A process group is not a descendant registry. This module therefore treats
 * /proc as evidence, never as authority by itself:
 *  - the leader (pid, starttime) token is recorded at spawn;
 *  - every descendant inherits an internal marker environment variable;
 *  - a group is signalled only when a live member matches the token or carries
 *    the marker. An unverified group is reported, not signalled;
 *  - TERM -> bounded grace -> KILL, then a final membership scan.
 *
 * Zombies are excluded from membership (they cannot be signalled and must not
 * turn a successful cleanup into "failed").
 */
import fs from 'node:fs';
import type { CleanupStatus, JobRecord } from './types.ts';

export interface ProcStat {
  pid: number;
  comm: string;
  state: string;
  ppid: number;
  pgid: number;
  sid: number;
  startTime: string;
}

export interface GroupScan {
  supported: boolean;
  live: ProcStat[];
  zombies: ProcStat[];
}

export const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

const PROC_SUPER_MAGIC = 0x9fa0;

// A directory named /proc is not enough. Reject foreign PID namespaces,
// restricted process listings and missing/masked procfs mounts.
export function hasProc(): boolean {
  try {
    if (process.platform !== 'linux' || fs.statfsSync('/proc').type !== PROC_SUPER_MAGIC ||
        fs.readlinkSync('/proc/self') !== String(process.pid)) return false;
    const mounts = fs.readFileSync('/proc/self/mountinfo', 'utf8').split('\n')
      .filter(line => line.split(' ')[4] === '/proc');
    if (mounts.length !== 1 || !mounts[0]!.includes(' - proc ')) return false;
    if (/[, ]hidepid=(?!0(?:,| |$)|off(?:,| |$))/.test(mounts[0]!)) return false;
    return readStat(process.pid) !== null;
  } catch {
    return false;
  }
}

export function readStat(pid: number): ProcStat | null {
  let raw: string;
  try {
    raw = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
  } catch {
    return null;
  }
  const close = raw.lastIndexOf(')');
  if (close === -1 || !raw.startsWith(`${pid} (`)) return null;
  const comm = raw.slice(raw.indexOf('(') + 1, close);
  const rest = raw.slice(close + 2).trim().split(/\s+/);
  if (!/^[A-Za-z]$/.test(rest[0] ?? '') ||
      ![1, 2, 3, 19].every(i => /^\d+$/.test(rest[i] ?? '') && Number.isSafeInteger(Number(rest[i])))) return null;
  return {
    pid,
    comm,
    state: rest[0]!,
    ppid: Number(rest[1]),
    pgid: Number(rest[2]),
    sid: Number(rest[3]),
    startTime: rest[19]!,
  };
}

/** Enumerate live and zombie members of a process group. */
export function scanGroup(pgid: number): GroupScan {
  const live: ProcStat[] = [];
  const zombies: ProcStat[] = [];
  const unavailable = (): GroupScan => ({ supported: false, live: [], zombies: [] });
  if (!hasProc()) return unavailable();
  try {
    const names = fs.readdirSync('/proc');
    if (!names.includes('1') || !names.includes(String(process.pid))) return unavailable();
    if (pgid > 1 && !names.includes(String(pgid)) &&
        fs.statSync(`/proc/${pgid}`, { throwIfNoEntry: false })) return unavailable();
    for (const name of names) {
      if (!/^\d+$/.test(name)) continue;
      const st = readStat(Number(name));
      if (!st) {
        // Normal exit between readdir and read is harmless. A PID still
        // present but unreadable could be a member of the target group.
        if (fs.statSync(`/proc/${name}`, { throwIfNoEntry: false })) return unavailable();
        continue;
      }
      if (st.pgid !== pgid) continue;
      if (st.state === 'Z') zombies.push(st);
      else live.push(st);
    }
    if (!hasProc()) return unavailable();
    // Check an apparently empty group independently. Signal 0 only queries
    // existence; permission errors and inconsistent evidence are not success.
    if (pgid > 1 && live.length === 0 && zombies.length === 0) {
      try {
        process.kill(-pgid, 0);
        return unavailable();
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ESRCH') return unavailable();
      }
    }
    return { supported: true, live, zombies };
  } catch {
    return unavailable();
  }
}

export function groupPids(pgid: number): number[] {
  return scanGroup(pgid).live.map((p) => p.pid);
}

function environHas(pid: number, needle: string): boolean {
  let raw: Buffer;
  try {
    raw = fs.readFileSync(`/proc/${pid}/environ`);
  } catch {
    return false;
  }
  return raw.toString('utf8').split('\0').includes(needle);
}

export interface GroupIdentity {
  /** Internal env variable inherited by every descendant. */
  markerVar: string;
  markerValue: string;
  /** (pid, starttime) evidence, normally the session leader. */
  tokens: ReadonlyMap<number, string>;
}

function isVerified(member: ProcStat, identity: GroupIdentity): boolean {
  if (identity.tokens.get(member.pid) === member.startTime) return true;
  if (identity.markerValue.length === 0) return false;
  return environHas(member.pid, `${identity.markerVar}=${identity.markerValue}`);
}

export function verifiedMembers(members: readonly ProcStat[], identity: GroupIdentity): ProcStat[] {
  return members.filter((m) => isVerified(m, identity));
}

// Only cleanupGroup may signal, using the same snapshot that was verified.
// The detached Bash leader starts a new session, so foreign sessions cannot
// join the group. Recheck a live witness immediately before each signal.
function signalVerified(pgid: number, signal: 'SIGTERM' | 'SIGKILL',
                        scan: GroupScan, identity: GroupIdentity): boolean {
  if (pgid <= 1 || !scan.supported || !hasProc() ||
      scan.live.some(m => m.sid !== pgid)) return false;
  for (const member of scan.live) {
    if (!isVerified(member, identity)) continue;
    const now = readStat(member.pid);
    if (!now || now.pgid !== pgid || now.sid !== pgid || now.state === 'Z' ||
        now.startTime !== member.startTime) continue;
    try {
      process.kill(-pgid, signal);
      return true;
    } catch (error) {
      return (error as NodeJS.ErrnoException).code === 'ESRCH';
    }
  }
  return false;
}

async function waitGone(pgid: number, timeoutMs: number, pollMs: number): Promise<GroupScan> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const scan = scanGroup(pgid);
    if (!scan.supported || scan.live.length === 0 || Date.now() >= deadline) return scan;
    await sleep(pollMs);
  }
}

export interface CleanupOptions {
  pgid: number;
  graceMs: number;
  killWaitMs: number;
  identity: GroupIdentity;
  pollMs?: number;
}

export type CleanupEvidence = JobRecord['cleanup'];

/**
 * Verified cleanup used by natural exit, stop, timeout and shutdown. The result
 * is independent of the shell's exit code and of capture health.
 */
export async function cleanupGroup(options: CleanupOptions): Promise<CleanupEvidence> {
  const started = Date.now();
  const pollMs = options.pollMs ?? 20;
  const identity = options.identity;
  const first = scanGroup(options.pgid);
  if (!first.supported) {
    return { status: 'unknown', ms: Date.now() - started };
  }
  if (first.live.length === 0) {
    return { status: 'not_needed', ms: Date.now() - started, membersAtStart: 0, membersLeft: 0 };
  }

  const verified = verifiedMembers(first.live, identity);
  if (verified.length === 0) {
    // Evidence does not prove this group is ours; refuse instead of signalling
    // a possibly recycled/foreign group.
    return {
      status: 'incomplete',
      ms: Date.now() - started,
      membersAtStart: first.live.length,
      membersLeft: first.live.length,
      escaped: first.live.map((m) => m.pid),
    };
  }

  // A verified session leader still owning this group after the scan pins its
  // identity across that scan. Remember existing members for this stop only:
  // env -i children lose the inherited marker, and TERM can remove the leader.
  const tokens = new Map(identity.tokens);
  const leader = readStat(options.pgid);
  if (leader && leader.pgid === options.pgid && leader.sid === options.pgid &&
      identity.tokens.get(leader.pid) === leader.startTime) {
    for (const m of first.live) if (m.sid === leader.sid) tokens.set(m.pid, m.startTime);
  }
  if (!signalVerified(options.pgid, 'SIGTERM', first, { ...identity, tokens })) {
    return { status: 'unknown', ms: Date.now() - started, membersAtStart: first.live.length };
  }
  let current = await waitGone(options.pgid, options.graceMs, pollMs);
  if (!current.supported) {
    return { status: 'unknown', ms: Date.now() - started, membersAtStart: first.live.length };
  }
  if (current.live.length === 0) {
    return {
      status: 'complete',
      ms: Date.now() - started,
      membersAtStart: first.live.length,
      membersLeft: 0,
    };
  }

  // Re-verify between TERM and KILL. A group can lose every verified member
  // while an unverified process remains; never escalate on that evidence.
  const stillVerified = verifiedMembers(current.live, { ...identity, tokens });
  if (stillVerified.length === 0) {
    return {
      status: 'incomplete',
      ms: Date.now() - started,
      membersAtStart: first.live.length,
      membersLeft: current.live.length,
      escaped: current.live.map((m) => m.pid),
    };
  }

  if (!signalVerified(options.pgid, 'SIGKILL', current, { ...identity, tokens })) {
    return { status: 'unknown', ms: Date.now() - started, membersAtStart: first.live.length };
  }
  current = await waitGone(options.pgid, options.killWaitMs, pollMs);
  if (!current.supported) {
    return { status: 'unknown', ms: Date.now() - started, membersAtStart: first.live.length };
  }
  const status: CleanupStatus = current.live.length === 0 ? 'complete' : 'incomplete';
  const evidence: CleanupEvidence = {
    status,
    ms: Date.now() - started,
    membersAtStart: first.live.length,
    membersLeft: current.live.length,
  };
  if (current.live.length > 0) evidence.escaped = current.live.map((m) => m.pid);
  return evidence;
}

export function isClean(cleanup: JobRecord['cleanup']): boolean {
  return cleanup.status === 'complete' || cleanup.status === 'not_needed';
}
