import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { DEFAULT_CONFIG, loadConfig } from '../src/config.ts';
import fs from 'node:fs/promises';
import { retainJobs, storagePressure } from '../src/retention.ts';
import { FileOutboxStore, eventFileName } from '../src/outbox.ts';
import { createDeliveryModule } from '../src/delivery.ts';
import { createHarness, captureHooks } from './runtime-helpers.ts';
import { createProcessManager } from '../src/runtime/manager.ts';
import type { ProcessEvent } from '../src/delivery-contract.ts';

function event(id: string, jobId = 'job-1'): ProcessEvent {
  return { schema: 1, id, jobId, owner: { sessionId: 's', runtimeId: 'rt', anchorEntryId: 'anchor', rootToolCallId: 'call' }, createdAt: Date.now(), kind: 'terminal', notify: 'off', stdoutPath: '/private/stdout.log', stderrPath: '/private/stderr.log', text: 'done', terminal: { status: 'succeeded', exitCode: 0, signal: null, reason: 'natural' } };
}
async function temp(t: test.TestContext) {
  const root = await mkdtemp(path.join(os.tmpdir(), 'pi-opt-'));
  t.after(() => rm(root, { recursive: true, force: true })); return root;
}

test('trusted config defaults and strict validation, no writes on invalid config', async (t) => {
  const root = await temp(t);
  assert.deepEqual(loadConfig(root), DEFAULT_CONFIG);
  const file = path.join(root, 'processes-local.json');
  await writeFile(file, JSON.stringify({ maxRunning: 3, retentionDays: 2, maxStorageBytes: 8192 }));
  assert.deepEqual(loadConfig(root), { maxRunning: 3, retentionDays: 2, maxStorageBytes: 8192 });
  for (const input of ['{', 'null', '[]', '{"maxRunning":0}', '{"maxRunning":1025}', '{"maxStorageBytes":1e100}', '{"retentionDays":1.5}', '{"unknown":1}']) {
    await writeFile(file, input); assert.throws(() => loadConfig(root), /Invalid/);
  }
  assert.deepEqual(await readdir(root), ['processes-local.json']);
});

test('configured concurrency rejects reservations but never completed lifetime count', async () => {
  const h = createHarness({ maxRunning: 1 });
  try {
    const cap = captureHooks();
    await h.manager.start({ id: 'one', command: 'sleep 20', cwd: h.root, jobDir: h.jobDir('one') }, cap.hooks());
    await assert.rejects(h.manager.start({ id: 'two', command: 'true', cwd: h.root, jobDir: h.jobDir('two') }, cap.hooks()), /at most 1 live/);
    await h.manager.stop('one');
    await h.manager.start({ id: 'two', command: 'true', cwd: h.root, jobDir: h.jobDir('two') }, captureHooks().hooks());
  } finally { await h.dispose(); }
  for (const maxRunning of [Infinity, NaN, 0, -1, 1.2]) assert.throws(() => createProcessManager({ maxRunning, sessionId: 's', runtimeId: 'rt', runtimeDir: '/unused' }));
});

test('1000 immutable outbox archives: bounded hot set, zero history reads at boundaries, direct archive lookup', async (t) => {
  const root = await temp(t); const store = new FileOutboxStore(root);
  for (let i = 0; i < 1000; i++) {
    const e = event(`ev-${i}`, `job-${i}`); await store.append(e);
    await store.updateEvidence(e.id, { eventId: e.id, recordedAt: i, attempts: [], ...(i % 2 ? { retired: 'intentional-stop' as const } : { accepted: { entryId: 'entry', batchId: 'batch', at: i } }) });
  }
  assert.equal((await store.list()).length, 128);
  const before = { ...store.io };
  for (let i = 0; i < 100; i++) await store.list();
  assert.deepEqual(store.io, before, 'list performs neither record reads nor readdir');
  const cold = new FileOutboxStore(root);
  assert.equal((await cold.list()).length, 0);
  assert.deepEqual(cold.io, { directoryScans: 0, recordReads: 0 }, 'cold reads only active index, not history');
  assert.equal((await cold.listJob('job-0'))[0].evidence.accepted?.entryId, 'entry');
  assert.equal(cold.io.recordReads, 1);
  assert.equal((await readdir(root)).filter((n) => n.startsWith('ev-')).length, 1000);
  assert.equal(await cold.hasEvent('ev-0'), true, 'archived stable IDs remain idempotent');
  const delivery = createDeliveryModule({ store: cold, sessionId: 's', runtimeId: 'rt', port: { snapshot: () => ({ sessionId: 's', runtimeId: 'rt', idle: true, pendingMessages: false, branchEntryIds: new Set(['anchor']), receipts: [] }), send: () => assert.fail('off event must not send') } });
  const beforeRecord = { ...cold.io };
  await delivery.record(event('new-event', 'new-job'));
  assert.equal(cold.io.recordReads - beforeRecord.recordReads, 2, 'record reads only its own stable ID, never the 1000 archived rows');
  const beforeBoundary = { ...cold.io };
  for (let i = 0; i < 100; i++) await delivery.safeIdle('external-event');
  assert.deepEqual(cold.io, beforeBoundary, '100 actual delivery boundaries do no historical reads or scans');
  await delivery.dispose();
});

test('retired ancestry stays irreversible beyond hot history eviction', async (t) => {
  const root = await temp(t); const store = new FileOutboxStore(root);
  const branch = new Set(['anchor']);
  const delivery = createDeliveryModule({ store, sessionId: 's', runtimeId: 'rt', port: { snapshot: () => ({ sessionId: 's', runtimeId: 'rt', idle: true, pendingMessages: false, branchEntryIds: branch, receipts: [] }), send: () => assert.fail('must not wake') } });
  await delivery.record({ ...event('first'), notify: 'turn' });
  branch.clear(); await delivery.branchChanged();
  for (let i = 0; i < 150; i++) await delivery.record({ ...event(`off-${i}`), owner: { ...event('x').owner, anchorEntryId: `other-${i}` } });
  branch.add('anchor');
  await delivery.record({ ...event('late'), notify: 'turn' });
  await delivery.safeIdle('external-event');
  assert.equal((await delivery.inspect('job-1')).find((e) => e.eventId === 'late')?.retired, 'branch-diverged');
  await delivery.dispose();
});

async function bundle(root: string, id: string, ended: number, override: Record<string, unknown> = {}, settled = true) {
  const dir = path.join(root, 's', 'rt', id); await mkdir(dir, { recursive: true });
  await writeFile(path.join(dir, 'stdout.log'), 'raw'.repeat(1024));
  await writeFile(path.join(dir, 'stderr.log'), '');
  await writeFile(path.join(dir, 'events.jsonl'), '{}\n');
  await writeFile(path.join(dir, 'meta.json'), JSON.stringify({ id, sessionId: 's', runtimeId: 'rt', state: 'succeeded', endedAt: ended, cleanup: { status: 'complete' }, ...override }));
  if (settled) await writeFile(path.join(dir, 'settled.json'), JSON.stringify({ id }));
  return dir;
}

test('retention age OR quota: whole bundles, pending/uncertain/unknown/live protection and lock', async (t) => {
  const root = await temp(t), now = Date.now(), old = now - 8 * 86400000;
  await bundle(root, 'aged', old); await bundle(root, 'recent', now);
  await bundle(root, 'live', old, { state: 'running' });
  await bundle(root, 'unknown', old, { state: 'unknown' });
  await bundle(root, 'incomplete', old, { cleanup: { status: 'incomplete' } });
  await bundle(root, 'startup', old, {}, false);
  await bundle(root, 'pending', old); await bundle(root, 'uncertain', old);
  const outbox = new FileOutboxStore(path.join(root, 's', 'rt', 'delivery'));
  for (const id of ['pending', 'uncertain']) {
    const e = { ...event(`event-${id}`, id), notify: 'turn' as const }; await outbox.append(e);
    if (id === 'uncertain') await outbox.updateEvidence(e.id, { eventId: e.id, recordedAt: old, attempts: [{ batchId: 'batch', at: old, wake: true }] });
  }
  const terminal = event('aged-event', 'aged'); await outbox.append(terminal);
  let result = await retainJobs(root, DEFAULT_CONFIG, now);
  assert.equal(result.deleted, 1);
  await assert.rejects(readFile(path.join(root, 's', 'rt', 'aged', 'stdout.log')), /ENOENT/);
  await assert.rejects(readFile(path.join(outbox.directory, eventFileName(terminal.id))), /ENOENT/);
  assert.equal((await readFile(path.join(root, 's', 'rt', 'recent', 'stdout.log'), 'utf8')).length, 3072);
  result = await retainJobs(root, { ...DEFAULT_CONFIG, maxStorageBytes: 1 }, now);
  assert.equal(result.deleted, 1, 'quota removes younger eligible job');
  assert.match(result.warning!, /soft limit/);
  for (const id of ['live', 'unknown', 'incomplete', 'startup', 'pending', 'uncertain']) assert.equal((await readFile(path.join(root, 's', 'rt', id, 'stdout.log'), 'utf8')).length, 3072);
  await mkdir(path.join(root, '.retention-lock'));
  assert.match((await retainJobs(root, DEFAULT_CONFIG, now)).warning!, /busy or stale/);
});

test('retention drops only matching indexes for safely settled jobs', async t => {
  const root = await temp(t), now = Date.now(), old = now - 8 * 86400000;
  const index = path.join(root, 's', 'index');
  await mkdir(index, {recursive:true});
  for (const id of ['expired-job','foreign-index','running','uncertain','other-runtime']) {
    await bundle(root,id,old,id==='running'?{state:'running'}:id==='uncertain'?{cleanup:{status:'unknown'}}:
      id==='other-runtime'?{runtimeId:'wrong'}:{});
    await writeFile(path.join(index,id+'.json'),JSON.stringify({runtimeId:id==='foreign-index'?'rt2':'rt'}));
  }
  assert.equal((await retainJobs(root,DEFAULT_CONFIG,now)).deleted,2);
  await assert.rejects(readFile(path.join(index,'expired-job.json')), /ENOENT/);
  for (const id of ['foreign-index','running','uncertain','other-runtime']) assert.ok(await readFile(path.join(index,id+'.json')));
  assert.equal((await retainJobs(root,DEFAULT_CONFIG,now)).deleted,0);
});

test('pressure checks free disk space, evicts clean archives first and respects live data', async t => {
  const root = await temp(t);
  const old = await bundle(root,'old',Date.now()-1);
  const live = await bundle(root,'live',Date.now(),{state:'running'},false);
  let free = 0;
  t.mock.method(fs,'statfs',async()=>({bsize:4096,bavail:free}));
  assert.equal(await storagePressure(root,DEFAULT_CONFIG),'low free disk space');
  await assert.rejects(readFile(path.join(old,'meta.json')), /ENOENT/);
  assert.ok(await readFile(path.join(live,'meta.json')));
  free = 100000;
  assert.equal(await storagePressure(root,DEFAULT_CONFIG),undefined);
  const recent = await bundle(root,'recent',Date.now());
  assert.equal(await storagePressure(root,{...DEFAULT_CONFIG,maxStorageBytes:5000}),undefined);
  await assert.rejects(readFile(path.join(recent,'meta.json')), /ENOENT/);
  assert.ok(await readFile(path.join(live,'meta.json')));
});

test('quota uses oldest eligible first; expiry recovery is idempotent; corrupt delivery fails closed', async (t) => {
  const root = await temp(t), now = Date.now();
  const older = await bundle(root, 'older', now - 1000), younger = await bundle(root, 'younger', now);
  const result = await retainJobs(root, { ...DEFAULT_CONFIG, maxStorageBytes: 5000 }, now);
  assert.equal(result.deleted, 1);
  await assert.rejects(readFile(path.join(older, 'meta.json')), /ENOENT/);
  assert.ok(await readFile(path.join(younger, 'meta.json')));
  const { rename } = await import('node:fs/promises'); await rename(younger, younger + '.expired');
  assert.equal((await retainJobs(root, DEFAULT_CONFIG, now)).deleted, 1);
  await bundle(root, 'protected', now - 8 * 86400000);
  const delivery = path.join(root, 's', 'rt', 'delivery'); await mkdir(delivery);
  await writeFile(path.join(delivery, eventFileName('corrupt')), '{');
  assert.equal((await retainJobs(root, DEFAULT_CONFIG, now)).deleted, 0);
});
