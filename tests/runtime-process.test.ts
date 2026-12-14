import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { RUNTIME_LIMITS } from '../src/runtime/manager.ts';
import { cleanupGroup, readStat, scanGroup } from '../src/runtime/proc.ts';
import {
  captureHooks,
  createHarness,
  fileMode,
  shellQuote,
  sleep,
  waitFor,
  writeBigFixture,
} from './runtime-helpers.ts';

const CWD = process.cwd();

test('silent success and exit 7 keep execution, capture and file evidence separate', async () => {
  const h = createHarness();
  try {
    const silentHooks = captureHooks();
    const silent = await h.manager.start(
      { id: 'silent', command: 'true', cwd: h.root, jobDir: h.jobDir('silent') },
      silentHooks.hooks(),
    );
    const silentTerm = await silentHooks.waitTerminal();
    assert.equal(silentTerm.state, 'succeeded');
    assert.equal(silentTerm.deadlineAt, null);
    assert.equal(silentTerm.exitCode, 0);
    assert.equal(silentTerm.signal, null);
    assert.equal(silentTerm.capture.status, 'complete');
    assert.equal(silentTerm.capture.bytes.stdout, 0);
    assert.equal(silentTerm.capture.bytes.stderr, 0);
    assert.ok(path.isAbsolute(silent.logs.stdout));
    assert.equal(fileMode(silentTerm.logs.stdout), 0o600);
    assert.equal(fileMode(silentTerm.logs.stderr), 0o600);
    assert.equal(fileMode(path.join(h.jobDir('silent'), 'meta.json')), 0o600);
    assert.equal(fileMode(path.join(h.jobDir('silent'), 'events.jsonl')), 0o600);

    const failedHooks = captureHooks();
    await h.manager.start(
      { id: 'exit7', command: "printf 'boom\\n' >&2; exit 7", cwd: h.root, jobDir: h.jobDir('exit7') },
      failedHooks.hooks(),
    );
    const failed = await failedHooks.waitTerminal();
    assert.equal(failed.state, 'failed');
    assert.equal(failed.exitCode, 7);
    assert.equal(fs.readFileSync(failed.logs.stderr, 'utf8'), 'boom\n');
  } finally {
    await h.dispose();
  }
});

test('>2 MiB stdout and stderr are byte-exact through split UTF-8 writes', async () => {
  const h = createHarness();
  try {
    const fixture = writeBigFixture(h.root);
    assert.ok(fixture.stdout.length > 2 * 1024 * 1024);
    assert.ok(fixture.stderr.length > 2 * 1024 * 1024);
    const cap = captureHooks();
    const record = await h.manager.start(
      {
        id: 'big',
        command: fixture.command,
        cwd: h.root,
        jobDir: h.jobDir('big'),
        patterns: ['READY', '--TAIL-OUT--'],
      },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal(20_000);
    assert.equal(terminal.state, 'succeeded');
    assert.equal(terminal.capture.status, 'complete');
    assert.equal(terminal.capture.bytes.stdout, fixture.stdout.length);
    assert.equal(terminal.capture.bytes.stderr, fixture.stderr.length);
    assert.ok(fs.readFileSync(record.logs.stdout).equals(fixture.stdout));
    assert.ok(fs.readFileSync(record.logs.stderr).equals(fixture.stderr));
    assert.ok(cap.events.some((e) => e.kind === 'pattern' && e.pattern === 'READY'));
    assert.ok(
      cap.events.some((e) => e.kind === 'pattern' && e.pattern === '--TAIL-OUT--'),
      'a final marker must survive the bounded drain',
    );
  } finally {
    await h.dispose();
  }
});

test('immediate READY then exit loses neither the pattern nor the exact bytes', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    const record = await h.manager.start(
      {
        id: 'ready-exit',
        command: "printf 'READY\\n'",
        cwd: h.root,
        jobDir: h.jobDir('ready-exit'),
        patterns: ['READY'],
      },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal();
    assert.equal(terminal.state, 'succeeded');
    assert.equal(terminal.capture.bytes.stdout, 6);
    assert.equal(fs.readFileSync(record.logs.stdout, 'utf8'), 'READY\n');
    assert.ok(cap.events.some((e) => e.kind === 'pattern' && e.pattern === 'READY'));
    assert.ok(cap.events.some((e) => e.kind === 'terminal'));
  } finally {
    await h.dispose();
  }
});

test('a READY match does not stop a live server; explicit stop cleans the group', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    const record = await h.manager.start(
      {
        id: 'server',
        command: "printf 'READY\\n'; sleep 30",
        cwd: h.root,
        jobDir: h.jobDir('server'),
        patterns: ['READY'],
      },
      cap.hooks(),
    );
    await cap.waitEvent((e) => e.kind === 'pattern' && e.pattern === 'READY');
    const inspected = await h.manager.inspect('server');
    assert.equal(inspected.length, 1);
    assert.equal(inspected[0]!.state, 'running');
    assert.notEqual(readStat(record.pid!), null);
    const stopped = await h.manager.stop('server');
    assert.equal(stopped.state, 'stopped');
    assert.equal(stopped.cause, 'stop');
    assert.equal(stopped.cleanup.status, 'complete');
    assert.equal(scanGroup(record.pgid!).live.length, 0);
  } finally {
    await h.dispose();
  }
});

test('a 5 MiB single line is captured fully while matching stays bounded', async () => {
  const h = createHarness();
  try {
    const code = "process.stdout.write('x'.repeat(5*1024*1024)+'END-MARK\\n')";
    const command = `${shellQuote(process.execPath)} -e ${shellQuote(code)}`;
    const cap = captureHooks();
    const record = await h.manager.start(
      {
        id: 'longline',
        command,
        cwd: h.root,
        jobDir: h.jobDir('longline'),
        patterns: ['END-MARK'],
      },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal(20_000);
    assert.equal(terminal.state, 'succeeded');
    assert.equal(terminal.capture.bytes.stdout, 5 * 1024 * 1024 + 'END-MARK\n'.length);
    assert.equal(fs.statSync(record.logs.stdout).size, terminal.capture.bytes.stdout);
    const match = cap.events.find((e) => e.kind === 'pattern' && e.pattern === 'END-MARK');
    assert.ok(match);
    assert.equal(match.excerptTruncated, true);
    assert.ok(match.excerpt!.length <= 200 + 'END-MARK'.length + 200);
    assert.ok(match.excerpt!.endsWith('END-MARK'));
  } finally {
    await h.dispose();
  }
});

test('repeat cooldown counts suppressed occurrences without replaying them', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    await h.manager.start(
      {
        id: 'cooldown',
        command: "printf 'PING\\nPING\\nPING\\n'; sleep 1.1; printf 'PING\\nPING\\n'",
        cwd: h.root,
        jobDir: h.jobDir('cooldown'),
        patterns: ['PING'],
        repeat: true,
        cooldownMs: 1000,
      },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal(10_000);
    assert.equal(terminal.state, 'succeeded');
    const matches = cap.events.filter((e) => e.kind === 'pattern' && e.pattern === 'PING');
    assert.ok(matches.length >= 2, `expected at least 2 reports, got ${matches.length}`);
    assert.ok(matches.some((e) => (e.suppressedCount ?? 0) >= 1));
    assert.ok(matches.every((e) => !e.excerpt || e.excerpt.length < 1024));
  } finally {
    await h.dispose();
  }
});

test('abort before acknowledgement launches nothing and leaves no owned group', async () => {
  const h = createHarness();
  try {
    const ac = new AbortController();
    const cap = captureHooks();
    const abortDir = h.jobDir('abort');
    const pending = h.manager.start(
      { id: 'abort', command: 'sleep 30', cwd: h.root, jobDir: abortDir },
      cap.hooks(ac.signal),
    );
    ac.abort();
    let pgid: number | null | undefined;
    await assert.rejects(pending, (err: { code?: string; details?: { pgid?: number | null } }) => {
      assert.equal(err.code, 'aborted');
      pgid = err.details?.pgid;
      return true;
    });
    const abortedPgid = pgid;
    if (typeof abortedPgid === 'number' && abortedPgid > 0) {
      await waitFor(() => scanGroup(abortedPgid).live.length === 0, 3000, 'aborted group cleanup');
    }
    assert.deepEqual(await h.manager.inspect('abort'), []);
    assert.equal(fs.existsSync(abortDir), false);
    assert.equal(cap.terminals.length, 0);
  } finally {
    await h.dispose();
  }
});

test('wall-clock timeout is deliberate and still cleans the group', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    await h.manager.start(
      { id: 'timeout', command: 'sleep 30', cwd: h.root, jobDir: h.jobDir('timeout'), timeoutMs: 150 },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal(5000);
    assert.equal(terminal.state, 'timed_out');
    assert.equal(terminal.cause, 'timeout');
    assert.equal(typeof terminal.deadlineAt, 'number');
    assert.ok((terminal.deadlineAt ?? 0) >= terminal.acceptedAt);
    assert.equal(terminal.cleanup.status, 'complete');
    assert.equal(scanGroup(terminal.pgid!).live.length, 0);
  } finally {
    await h.dispose();
  }
});

test('stop verifies a marker-free TERM-resistant child after its leader exits', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    const job = await h.manager.start({ id: 'clean-env', cwd: h.root, jobDir: h.jobDir('clean-env'),
      command: `env -i /bin/bash -c 'trap "" TERM; touch ready; exec /bin/sleep 8' & wait` }, cap.hooks());
    await waitFor(() => fs.existsSync(path.join(h.root, 'ready')), 3000, 'child ready');
    await h.manager.stop('clean-env');
    const end = await cap.waitTerminal();
    assert.equal(end.cleanup.status, 'complete');
    assert.equal(scanGroup(job.pgid!).live.length, 0);
  } finally { await h.dispose(); }
});
test('TERM-ignoring redirected child outlives the leader and is KILLed after grace', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    await h.manager.start(
      {
        id: 'stubborn',
        command: "bash -c 'trap \"\" TERM; exec sleep 30' >/dev/null 2>&1 & sleep 0.2; exit 0",
        cwd: h.root,
        jobDir: h.jobDir('stubborn'),
      },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal(10_000);
    assert.equal(terminal.state, 'succeeded');
    assert.equal(terminal.cause, 'natural');
    assert.equal(terminal.cleanup.status, 'complete');
    assert.ok((terminal.cleanup.membersAtStart ?? 0) >= 1);
    assert.equal(terminal.cleanup.membersLeft, 0);
    assert.equal(scanGroup(terminal.pgid!).live.length, 0);
  } finally {
    await h.dispose();
  }
});

test('natural leader exit with a live child still cleans the owned group', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    await h.manager.start(
      { id: 'natural-child', command: 'sleep 30 & sleep 0.2; exit 0', cwd: h.root, jobDir: h.jobDir('natural-child') },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal(10_000);
    assert.equal(terminal.state, 'succeeded');
    assert.equal(terminal.cause, 'natural');
    assert.equal(terminal.cleanup.status, 'complete');
    assert.ok((terminal.cleanup.membersAtStart ?? 0) >= 1);
    assert.equal(scanGroup(terminal.pgid!).live.length, 0);
  } finally {
    await h.dispose();
  }
});

test('stop is idempotent only once cleanup is established', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    await h.manager.start(
      { id: 'idempotent', command: 'sleep 30', cwd: h.root, jobDir: h.jobDir('idempotent') },
      cap.hooks(),
    );
    const first = await h.manager.stop('idempotent');
    assert.equal(first.state, 'stopped');
    assert.equal(first.cleanup.status, 'complete');
    const second = await h.manager.stop('idempotent');
    assert.deepEqual(second.cleanup, first.cleanup);
    assert.equal(second.state, 'stopped');
    assert.equal(second.pendingEvents, first.pendingEvents);
    assert.equal(scanGroup(first.pgid!).live.length, 0);
  } finally {
    await h.dispose();
  }
});

test('unrelated process groups are not signalled, including via a false identity', async () => {
  const h = createHarness();
  const bystander = spawn('/bin/bash', ['-c', 'sleep 30'], { detached: true, stdio: 'ignore' });
  try {
    await waitFor(() => readStat(bystander.pid!), 3000, 'bystander spawn');
    const cap = captureHooks();
    const record = await h.manager.start(
      { id: 'no-collateral', command: 'sleep 30', cwd: h.root, jobDir: h.jobDir('no-collateral') },
      cap.hooks(),
    );
    await h.manager.stop('no-collateral');
    assert.notEqual(readStat(bystander.pid!), null, 'manager stop must not touch an unrelated group');

    const refused = await cleanupGroup({
      pgid: bystander.pid!,
      graceMs: 100,
      killWaitMs: 100,
      identity: { markerVar: RUNTIME_LIMITS.markerEnv, markerValue: 'not-ours', tokens: new Map() },
    });
    assert.equal(refused.status, 'incomplete');
    assert.ok((refused.escaped ?? []).includes(bystander.pid!));
    assert.notEqual(readStat(bystander.pid!), null, 'unverified groups must be refused, not killed');
    assert.equal(scanGroup(record.pgid!).live.length, 0);
  } finally {
    try {
      process.kill(-bystander.pid!, 'SIGKILL');
    } catch {}
    await h.dispose();
  }
});

test('capture failure injection via /dev/full is visible and does not kill the job', async (t) => {
  if (!fs.existsSync('/dev/full')) {
    t.skip('/dev/full is not available');
    return;
  }
  const h = createHarness();
  try {
    const dir = h.jobDir('capture-fail');
    fs.symlinkSync('/dev/full', path.join(dir, 'stdout.log'));
    const code = "process.stdout.write('x'.repeat(1024*1024)); process.stderr.write('still-alive\\n')";
    const command = `${shellQuote(process.execPath)} -e ${shellQuote(code)}`;
    const cap = captureHooks();
    await h.manager.start(
      { id: 'capture-fail', command, cwd: h.root, jobDir: dir, patterns: ['never-present'] },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal(10_000);
    assert.equal(terminal.state, 'succeeded');
    assert.equal(terminal.exitCode, 0);
    assert.equal(terminal.capture.status, 'incomplete');
    assert.ok(terminal.capture.discarded.stdout > 0);
    assert.ok(terminal.capture.diagnostics.some((d) => d.stream === 'stdout' && d.code === 'ENOSPC'));
    assert.ok(cap.events.some((e) => e.kind === 'diagnostic' && e.code === 'ENOSPC'));
    assert.equal(fs.readFileSync(path.join(dir, 'stderr.log'), 'utf8'), 'still-alive\n');
  } finally {
    await h.dispose();
  }
});

test('inspect previews are bounded, sanitized and do not consume events', async () => {
  const h = createHarness();
  try {
    const code = [
      "for (let i = 0; i < 400; i++) process.stdout.write('\\u001b[31mline-' + i + '-' + '\u0436'.repeat(40) + '\\u001b[0m\\n')",
      "process.stdout.write('LAST-LINE\\n')",
    ].join(';');
    const command = `${shellQuote(process.execPath)} -e ${shellQuote(code)}`;
    const cap = captureHooks();
    await h.manager.start(
      { id: 'preview', command, cwd: h.root, jobDir: h.jobDir('preview') },
      cap.hooks(),
    );
    const terminal = await cap.waitTerminal(10_000);
    assert.equal(terminal.state, 'succeeded');
    const first = await h.manager.inspect('preview', { tailLines: 200, stream: 'both', maxBytes: 999_999 });
    assert.equal(first.length, 1);
    assert.ok(first[0]!.preview);
    assert.equal(Buffer.byteLength(first[0]!.preview!.stdout ?? '', 'utf8') <= 16 * 1024, true);
    assert.ok((first[0]!.preview!.stdout ?? '').includes('LAST-LINE'));
    assert.ok(!(first[0]!.preview!.stdout ?? '').includes('\u001b'));
    assert.equal(first[0]!.preview!.truncated, true);
    const second = await h.manager.inspect('preview', { tailLines: 200, stream: 'both', maxBytes: 999_999 });
    assert.deepEqual(second, first);
    const listing = await h.manager.inspect();
    assert.equal(listing.length, 1);
    assert.equal(listing[0]!.preview, undefined);
  } finally {
    await h.dispose();
  }
});

test('capacity: 16 live reservations; 150 sequential jobs without reload or lifetime cap', async () => {
  const h = createHarness();
  try {
    const live: string[] = [];
    for (let i = 0; i < RUNTIME_LIMITS.maxLiveJobs; i += 1) {
      const id = `live-${i}`;
      await h.manager.start(
        { id, command: 'sleep 30', cwd: h.root, jobDir: h.jobDir(id) },
        captureHooks().hooks(),
      );
      live.push(id);
    }
    await assert.rejects(
      h.manager.start(
        { id: 'live-over', command: 'sleep 30', cwd: h.root, jobDir: h.jobDir('live-over') },
        captureHooks().hooks(),
      ),
      (err: { code?: string }) => err.code === 'capacity',
    );
    for (const id of live) await h.manager.stop(id);

    for (let i = 0; i < 150; i += 1) {
      const id = `fill-${i}`;
      const cap = captureHooks();
      await h.manager.start({ id, command: 'true', cwd: h.root, jobDir: h.jobDir(id) }, cap.hooks());
      await cap.waitTerminal();
    }
    assert.equal((await h.manager.inspect()).length, 16, 'default list is bounded recent');
    assert.equal((await h.manager.inspect('fill-0')).length, 0, 'old clean record left hot cache');
    assert.equal(JSON.parse(fs.readFileSync(path.join(h.runtimeDir, 'fill-0', 'meta.json'), 'utf8')).state, 'succeeded');
  } finally {
    await h.dispose();
  }
});

test('shutdown fences an in-flight start and leaves no startup child', async () => {
  const h = createHarness();
  const cap = captureHooks();
  const startDir = h.jobDir('shutdown-race');
  try {
    const pending = h.manager.start(
      { id: 'shutdown-race', command: 'sleep 30', cwd: h.root, jobDir: startDir },
      cap.hooks(),
    );
    const shutdown = h.manager.shutdown();
    let pgid: number | null | undefined;
    await assert.rejects(pending, (err: { code?: string; details?: { pgid?: number | null } }) => {
      assert.equal(err.code, 'shutting_down');
      pgid = err.details?.pgid;
      return true;
    });
    const result = await shutdown;
    assert.ok(result.ms < 2000);
    const abortedPgid = pgid;
    if (typeof abortedPgid === 'number' && abortedPgid > 0) {
      await waitFor(() => scanGroup(abortedPgid).live.length === 0, 3000, 'startup child cleanup');
    }
    assert.deepEqual(await h.manager.inspect(), []);
    assert.equal(fs.existsSync(startDir), false);
    assert.equal(cap.terminals.length, 0);
    await assert.rejects(
      h.manager.start(
        { id: 'after-shutdown', command: 'sleep 30', cwd: h.root, jobDir: h.jobDir('after-shutdown') },
        captureHooks().hooks(),
      ),
      (err: { code?: string }) => err.code === 'shutting_down',
    );
  } finally {
    await h.dispose();
  }
});

test('watchdog is honestly unavailable when cat cannot be found', async () => {
  const h = createHarness({ watchdog: true });
  const oldPath = process.env.PATH;
  try {
    process.env.PATH = '';
    const cap = captureHooks();
    const record = await h.manager.start(
      { id: 'wd-unavailable', command: 'true', cwd: h.root, jobDir: h.jobDir('wd-unavailable') },
      cap.hooks(),
    );
    assert.equal(record.crashCleanup, 'unavailable');
    await cap.waitTerminal();
  } finally {
    process.env.PATH = oldPath;
    await h.dispose();
  }
});

test('shared shell watchdog kills verified groups after the owner is SIGKILLed', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'pi-runtime-watchdog-'));
  const runtimeDir = path.join(root, 'runtime');
  const jobDir = path.join(runtimeDir, 'wd-job');
  fs.mkdirSync(jobDir, { recursive: true, mode: 0o700 });
  const infoPath = path.join(root, 'info.json');
  const standinPath = path.join(root, 'standin.mjs');
  const managerUrl = pathToFileURL(path.join(CWD, 'src/runtime/manager.ts')).href;
  fs.writeFileSync(
    standinPath,
    [
      'import fs from "node:fs";',
      `import { createProcessManager } from ${JSON.stringify(managerUrl)};`,
      'const [runtimeDir, jobDir, infoPath] = process.argv.slice(2);',
      'const manager = createProcessManager({',
      '  sessionId: "sess-watchdog", runtimeId: "rt-watchdog", runtimeDir,',
      '  watchdog: true, stopGraceMs: 200, killWaitMs: 200, drainIdleMs: 50,',
      '});',
      'const record = await manager.start({',
      '  id: "wd-job", command: "sleep 300", cwd: process.cwd(), jobDir,',
      '}, { onEvent() {}, onTerminal() {} });',
      'fs.writeFileSync(infoPath, JSON.stringify({ pid: process.pid, pgid: record.pgid, crashCleanup: record.crashCleanup }));',
      'setInterval(() => {}, 1 << 30);',
      '',
    ].join('\n'),
  );
  const standin = spawn(process.execPath, [standinPath, runtimeDir, jobDir, infoPath], {
    cwd: CWD,
    stdio: ['ignore', 'ignore', 'inherit'],
  });
  const bystander = spawn('/bin/bash', ['-c', 'sleep 30'], { detached: true, stdio: 'ignore' });
  try {
    await waitFor(() => fs.existsSync(infoPath), 5000, 'watchdog stand-in info');
    const info = JSON.parse(fs.readFileSync(infoPath, 'utf8')) as { pid: number; pgid: number; crashCleanup: string };
    assert.equal(info.crashCleanup, 'armed');
    assert.notEqual(readStat(info.pgid), null);
    await waitFor(() => readStat(bystander.pid!), 3000, 'bystander spawn');
    process.kill(info.pid, 'SIGKILL');
    await waitFor(() => scanGroup(info.pgid).live.length === 0, 5000, 'watchdog group kill');
    assert.notEqual(readStat(bystander.pid!), null, 'watchdog must not kill an unrelated group');
  } finally {
    try {
      process.kill(-bystander.pid!, 'SIGKILL');
    } catch {}
    try {
      process.kill(standin.pid!, 'SIGKILL');
    } catch {}
    fs.rmSync(root, { recursive: true, force: true });
  }
});
