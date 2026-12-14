import assert from 'node:assert/strict';
import fs from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { captureHooks, createHarness, sleep } from './runtime-helpers.ts';
import { readStat, scanGroup } from '../src/runtime/proc.ts';

// Faults are local to this test process. No mounts or host settings change.
for (const fault of ['missing', 'empty', 'non-proc', 'restricted', 'malformed']) {
  test('preflight refuses ' + fault + ' procfs before launching', async t => {
    const h = createHarness();
    const dir = h.jobDir('start');
    const original = fs.readFileSync;
    if (fault === 'missing') t.mock.method(fs, 'statfsSync', () => { throw Error('missing'); });
    if (fault === 'non-proc') t.mock.method(fs, 'statfsSync', () => ({ type: 0 }));
    if (fault === 'empty') t.mock.method(fs, 'readdirSync', () => []);
    if (fault === 'restricted' || fault === 'malformed') {
      t.mock.method(fs, 'readFileSync', (file: string, encoding: BufferEncoding) => {
        if (fault === 'restricted' && file === '/proc/self/mountinfo')
          return '1 0 0:1 / /proc rw - proc proc rw,hidepid=2';
        if (fault === 'malformed' && file === '/proc/' + process.pid + '/stat') return 'bad stat';
        return original(file, encoding);
      });
    }
    try {
      await assert.rejects(h.manager.start({
        id: 'start', cwd: h.root, jobDir: dir, command: 'echo spawned > marker',
      }, captureHooks().hooks()), { code: 'procfs_unavailable', message: /No command was started/ });
      assert.equal(fs.existsSync(h.root + '/marker'), false);
      assert.deepEqual(await h.manager.inspect(), []);
    } finally {
      t.mock.restoreAll();
      await h.dispose();
    }
  });
}

for (const fault of ['none', 'missing', 'omitted', 'denied', 'after-term']) {
  test('verified stop with procfs fault: ' + fault, async t => {
    const h = createHarness({ stopGraceMs: 40, killWaitMs: 90, drainIdleMs: 50 });
    const cap = captureHooks();
    const job = await h.manager.start({
      id: 'running', cwd: h.root, jobDir: h.jobDir('running'),
      command: "trap '' TERM; echo READY; exec sleep 4", patterns: ['READY'],
    }, cap.hooks());
    const signals: Array<string | number | undefined> = [];
    const pid = job.pid!;
    const kill = process.kill;
    const read = fs.readFileSync;
    const list = fs.readdirSync;
    let lost = fault === 'missing';
    try {
      await cap.waitEvent(e => e.kind === 'pattern');
      t.mock.method(process, 'kill', (target: number, sig?: NodeJS.Signals | number) => {
        if (target === -pid && sig !== 0) signals.push(sig);
        const sent = kill(target, sig);
        if (fault === 'after-term' && sig === 'SIGTERM') lost = true;
        return sent;
      });
      t.mock.method(fs, 'readdirSync', (file: string) => {
        if (file === '/proc' && lost) throw Error('procfs lost');
        const entries = list(file);
        return file === '/proc' && fault === 'omitted' ? entries.filter(e => e !== String(pid)) : entries;
      });
      t.mock.method(fs, 'readFileSync', (file: string, encoding: BufferEncoding) => {
        if (fault === 'denied' && file === '/proc/' + pid + '/stat') throw Error('permission denied');
        return read(file, encoding);
      });
      const stopped = await h.manager.stop(job.id);
      if (fault === 'none') {
        assert.equal(stopped.state, 'stopped');
        assert.equal(stopped.cleanup.status, 'complete');
        assert.deepEqual(signals, ['SIGTERM', 'SIGKILL']);
      } else {
        assert.equal(stopped.state, 'unknown');
        assert.equal(stopped.cleanup.status, 'unknown');
        assert.equal(stopped.cleanup.membersLeft, undefined);
        assert.equal(stopped.control.available, false);
        assert.deepEqual(signals, fault === 'after-term' ? ['SIGTERM'] : []);
        t.mock.restoreAll();
        assert.equal(readStat(pid)?.pgid, pid);
        const retry = await h.manager.stop(job.id);
        assert.equal(retry.cleanup.status, 'complete');
        assert.equal(retry.state, 'stopped');
        assert.equal(retry.control.available, true);
      }
      await sleep(20);
      assert.equal(scanGroup(pid).supported, true);
      assert.deepEqual(scanGroup(pid).live, []);
    } finally {
      t.mock.restoreAll();
      await h.manager.stop(job.id);
      await h.dispose();
    }
  });
}

test('aborted launch retains the ID and control when rollback cannot verify the group', async t => {
  const h = createHarness({ watchdog: true });
  const ac = new AbortController();
  const id = 'rollback-job';
  try {
    const start = h.manager.start({
      id, cwd: h.root, jobDir: h.jobDir(id), command: 'exec sleep 6',
    }, captureHooks().hooks(ac.signal));
    t.mock.method(fs, 'readdirSync', () => { throw Error('procfs lost'); });
    ac.abort();
    await assert.rejects(start, { code: 'cleanup_unverified', message: /rollback-job.*process_stop/ });
    const [job] = await h.manager.inspect(id);
    assert.equal(job.state, 'unknown');
    assert.equal(job.cleanup.status, 'unknown');
    assert(fs.existsSync(job.logs.stdout));
    assert(fs.readFileSync(h.runtimeDir + '/watchdog.registry','utf8').includes(job.pgid + '|'));
    t.mock.restoreAll();
    const stopped = await h.manager.stop(id);
    assert.equal(stopped.state, 'stopped');
    assert.equal(stopped.cleanup.status, 'complete');
    assert.deepEqual(scanGroup(job.pgid!).live, []);
  } finally {
    t.mock.restoreAll();
    await h.dispose();
  }
});

test('watchdog can load the verifier under node_modules and refuses a foreign group', async () => {
  const h = createHarness();
  const cap = captureHooks();
  const job = await h.manager.start({
    id: 'foreign', cwd: h.root, jobDir: h.jobDir('foreign'), command: 'exec sleep 4',
  }, cap.hooks());
  try {
    const dir = h.root + '/node_modules/example/src/runtime';
    fs.mkdirSync(dir, { recursive: true });
    for (const name of ['watchdog.sh', 'watchdog-cleanup.mjs', 'proc.ts']) {
      fs.copyFileSync(fileURLToPath(new URL('../src/runtime/' + name, import.meta.url)), dir + '/' + name);
    }
    const registry = h.root + '/registry';
    const report = h.root + '/report';
    fs.writeFileSync(registry, job.pgid + '|' + '0'.repeat(32) + '|\n');
    const child = spawnSync('/bin/bash', [dir + '/watchdog.sh', registry, report, process.execPath],
      { input: '', timeout: 2500, encoding: 'utf8' });
    assert.equal(child.status, 0, child.stderr);
    assert.match(fs.readFileSync(report, 'utf8'), /cleanup=incomplete/);
    assert.equal(readStat(job.pid!)?.pgid, job.pgid);
  } finally {
    await h.dispose();
  }
});
