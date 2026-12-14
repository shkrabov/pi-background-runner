import fs, { lstat, mkdir, readFile, readdir, rename, rm } from 'node:fs/promises';
import path from 'node:path';
import type { ProcessConfig } from './config.ts';
import { RETIRED_REASONS } from './outbox.ts';

const SAFE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const TERMINAL = new Set(['succeeded', 'failed', 'stopped', 'timed_out']);
async function directories(dir: string): Promise<string[]> {
  try { return (await readdir(dir, { withFileTypes: true })).filter((e) => e.isDirectory() && SAFE.test(e.name)).map((e) => path.join(dir, e.name)); }
  catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') return []; throw e; }
}
async function bytes(dir: string): Promise<number> {
  let total = 0;
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const file = path.join(dir, entry.name);
    try {
      if (entry.isDirectory()) total += await bytes(file);
      else total += (await lstat(file)).size; // Never follow symlinks.
    } catch (error) {
      // Atomic metadata replacement and concurrent expiry can remove a name.
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    }
  }
  return total;
}
interface Candidate { dir: string; ended: number; size: number; related: string[] }
// Leave room for metadata and delivery evidence. This is a soft threshold,
// not a reservation: another runtime can write while the scan is in flight.
const FREE_RESERVE = 16 * 1024 * 1024;
async function available(root: string): Promise<number> {
  const stat = await fs.statfs(root);
  return stat.bavail * stat.bsize;
}

export async function storagePressure(root: string, config: ProcessConfig): Promise<string | undefined> {
  const usage = await bytes(root);
  const free = await available(root);
  if (usage < config.maxStorageBytes && free > FREE_RESERVE) return;
  await retainJobs(root, config);
  if (await available(root) <= FREE_RESERVE) return 'low free disk space';
  if (await bytes(root) >= config.maxStorageBytes) return 'shared process storage budget reached';
}

/** Scheduled or pressure-triggered sweep. A crash-stale lock fails closed. */
export async function retainJobs(root: string, config: ProcessConfig, now = Date.now()): Promise<{ deleted: number; warning?: string }> {
  await mkdir(root, { recursive: true, mode: 0o700 });
  const lock = path.join(root, '.retention-lock');
  try { await mkdir(lock, { mode: 0o700 }); }
  catch (e) { if ((e as NodeJS.ErrnoException).code === 'EEXIST') return { deleted: 0, warning: 'Retention busy or stale .retention-lock; no deletion performed.' }; throw e; }
  try {
    let total = await bytes(root);
    let free = await available(root);
    const candidates: Candidate[] = [];
    for (const session of await directories(root)) for (const runtime of await directories(session)) {
      if (path.basename(runtime) === 'index') continue;
      // Freeze eligibility before enumerating delivery rows. A job that
      // settles during this scan may have just appended a pending wake.
      const settledDirs: string[] = [];
      for (const dir of await directories(runtime)) {
        if (path.basename(dir) === 'delivery') continue;
        try {
          if ((await lstat(path.join(dir, 'settled.json'))).isFile()) settledDirs.push(dir);
        } catch { /* Missing or uncertain fence: keep the job. */ }
      }
      if (!settledDirs.length) continue;
      const delivery = path.join(runtime, 'delivery');
      const related = new Map<string, string[]>();
      const pending = new Set<string>();
      let deliveryKnown = true;
      let names: string[] = [];
      try { names = await readdir(delivery); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') deliveryKnown = false; }
      for (const name of names.filter((n) => /^ev-[0-9a-f]{64}\.json$/.test(n))) {
        try {
          const row = JSON.parse(await readFile(path.join(delivery, name), 'utf8'));
          if (!SAFE.test(row.event.jobId) || row.evidence.eventId !== row.event.id || !Array.isArray(row.evidence.attempts)) throw new Error('invalid outbox');
          if (!['off', 'turn', 'context'].includes(row.event.notify) || (row.evidence.retired !== undefined && !RETIRED_REASONS.includes(row.evidence.retired)) || (row.evidence.accepted !== undefined && (typeof row.evidence.accepted?.entryId !== 'string' || typeof row.evidence.accepted?.batchId !== 'string' || !Number.isFinite(row.evidence.accepted?.at)))) throw new Error('uncertain delivery evidence');
          const id = row.event.jobId;
          related.set(id, [...(related.get(id) ?? []), path.join(delivery, name)]);
          if (row.event.notify !== 'off' && !row.evidence.accepted && !row.evidence.retired) pending.add(id);
        } catch { deliveryKnown = false; }
      }
      for (const dir of settledDirs) {
        if (path.basename(dir) === 'delivery') continue;
        const size = await bytes(dir);
        try {
          const meta = JSON.parse(await readFile(path.join(dir, 'meta.json'), 'utf8'));
          // This fence is written only after final capture and durable outbox recording.
          const settled = JSON.parse(await readFile(path.join(dir, 'settled.json'), 'utf8'));
          const id = path.basename(dir).replace(/\.expired$/, '');
          if (meta.sessionId !== path.basename(session) || meta.runtimeId !== path.basename(runtime) ||
              meta.id !== id || settled.id !== id || !TERMINAL.has(meta.state) || !Number.isFinite(meta.endedAt) || !['complete', 'not_needed'].includes(meta.cleanup?.status) || !deliveryKnown || pending.has(id)) continue;
          const files = [...(related.get(id) ?? []), path.join(delivery, `job-${id}.index`)];
          const indexDir = path.join(session, 'index');
          const index = path.join(indexDir, id + '.json');
          try {
            if ((await lstat(indexDir)).isDirectory() && (await lstat(index)).isFile() &&
                JSON.parse(await readFile(index, 'utf8')).runtimeId === meta.runtimeId) files.push(index);
          } catch { /* Never delete a missing or unverified lookup. */ }
          let relatedSize = 0;
          for (const file of files) { try { relatedSize += (await lstat(file)).size; } catch {} }
          candidates.push({ dir, ended: meta.endedAt, size: size + relatedSize, related: files });
        } catch { /* Unknown/startup/incomplete metadata is protected, not guessed terminal. */ }
      }
    }
    let deleted = 0;
    for (const candidate of candidates.sort((a, b) => a.ended - b.ended)) {
      if (!candidate.dir.endsWith('.expired') && now - candidate.ended <= config.retentionDays * 86400000 && total < config.maxStorageBytes && free > FREE_RESERVE) continue;
      // Rename is the expiry point: inspect now returns not_found, never dead log links.
      const expired = candidate.dir.endsWith('.expired') ? candidate.dir : candidate.dir + '.expired';
      if (expired !== candidate.dir) await rename(candidate.dir, expired);
      for (const file of candidate.related) await rm(file, { force: true });
      await rm(expired, { recursive: true, force: true });
      total -= candidate.size; deleted++;
      if (free <= FREE_RESERVE) free = await available(root);
    }
    return { deleted, ...(total > config.maxStorageBytes ? { warning: 'Process storage soft limit exceeded; protected jobs or delivery evidence retained.' } : {}) };
  } finally { await rm(lock, { recursive: true, force: true }); }
}
