/**
 * Regression tests for the bounded streaming literal matcher.
 *
 * These pin two matcher regressions and the invariants that keep
 * them fixed:
 *  1. a marker inside a large single chunk must be reported by the same feed()
 *     call, not lost when the scan window slides past it;
 *  2. a short literal must never be delayed by a longer pattern in the same
 *     matcher (no shared "max literal length" safety delay).
 *
 * They also pin piece/UTF-8 boundary handling, one-shot/no-double-report,
 * repeat cooldown accounting, non-overlap and bounded memory.
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { BoundedMatcher } from '../src/runtime/matcher.ts';
import { captureHooks, createHarness } from './runtime-helpers.ts';

const LONG_ABSENT = 'z'.repeat(256);

function feedChunks(chunks: Buffer[], options: { repeat?: boolean; cooldownMs?: number } = {}) {
  const matcher = new BoundedMatcher({ patterns: ['READY', LONG_ABSENT], ...options });
  const reports = [];
  for (const chunk of chunks) reports.push(...matcher.feed('stdout', chunk));
  reports.push(...matcher.end('stdout'));
  return { matcher, reports };
}

test('matcher: a marker at the start, middle or end of one 64 KiB chunk is reported in that feed call', () => {
  const cases: Array<[string, Buffer]> = [
    ['start', Buffer.from('READY' + 'x'.repeat(65_536))],
    ['middle', Buffer.from('x'.repeat(32_768) + 'READY' + 'x'.repeat(32_768))],
    ['end', Buffer.from('x'.repeat(65_536) + 'READY')],
  ];
  for (const [where, payload] of cases) {
    const matcher = new BoundedMatcher({ patterns: ['READY'] });
    const reports = matcher.feed('stdout', payload);
    assert.equal(reports.length, 1, `marker at chunk ${where}`);
    assert.equal(reports[0]!.pattern, 'READY', `marker at chunk ${where}`);
    assert.equal(reports[0]!.stream, 'stdout');
    assert.ok(reports[0]!.excerpt.includes('READY'), `excerpt at chunk ${where}`);
    assert.equal(
      reports[0]!.offset,
      where === 'start' ? 0 : where === 'middle' ? 32_768 : 65_536,
      `offset at chunk ${where}`,
    );
    // Nothing may be left for end(): the match was complete in that chunk.
    assert.deepEqual(matcher.end('stdout'), [], `marker at chunk ${where}`);
  }
});

test('matcher: a short literal is reported immediately even when a much longer literal is configured', () => {
  const matcher = new BoundedMatcher({ patterns: ['READY', LONG_ABSENT] });
  const first = matcher.feed('stdout', Buffer.from('READY\n'));
  assert.equal(first.length, 1);
  assert.equal(first[0]!.pattern, 'READY');
  // The long literal is absent; it must not hold back or emit anything.
  assert.ok(!first.some((r) => r.pattern === LONG_ABSENT));
  assert.deepEqual(matcher.feed('stdout', Buffer.alloc(0)), []);
  assert.deepEqual(matcher.end('stdout'), []);
});

test('matcher: a short literal completed across chunks fires on the completing chunk, long literal still absent', () => {
  const matcher = new BoundedMatcher({ patterns: ['READY', LONG_ABSENT] });
  assert.deepEqual(matcher.feed('stdout', Buffer.from('REA')), []);
  const reports = matcher.feed('stdout', Buffer.from('DY'));
  assert.equal(reports.length, 1);
  assert.equal(reports[0]!.pattern, 'READY');
  assert.deepEqual(matcher.end('stdout'), []);
});

test('matcher: a literal spanning a bounded scan piece inside one huge feed is found exactly once', () => {
  const pattern = '\u0436'.repeat(120); // 120 chars, fits the 256 UTF-8 byte contract
  const payload = Buffer.from('x'.repeat(4096 - 60) + pattern + 'x'.repeat(4096), 'utf8');
  const matcher = new BoundedMatcher({ patterns: [pattern] });
  const reports = matcher.feed('stdout', payload);
  assert.equal(reports.length, 1);
  assert.equal(reports[0]!.pattern, pattern);
  assert.equal(reports[0]!.offset, 4096 - 60);
  assert.ok(reports[0]!.excerpt.includes(pattern.slice(0, 12)));
  assert.deepEqual(matcher.end('stdout'), []);
});

test('matcher: UTF-8 and literal splits across chunk boundaries at every chunk size', () => {
  const marker = '\u0421\u041e\u0411\u042b\u0422\u0418\u0415-€-\u0413\u041e\u0422\u041e\u0412\u041e';
  const payload = Buffer.from('x'.repeat(20_000) + marker + 'y'.repeat(20_000), 'utf8');
  for (const size of [1, 2, 3, 5, 7, 4_095, 4_096, 4_097, 65_536]) {
    const matcher = new BoundedMatcher({ patterns: [marker] });
    const reports = [];
    for (let off = 0; off < payload.length; off += size) {
      reports.push(...matcher.feed('stdout', payload.subarray(off, off + size)));
    }
    reports.push(...matcher.end('stdout'));
    assert.equal(reports.length, 1, `chunk size ${size}`);
    assert.equal(reports[0]!.pattern, marker, `chunk size ${size}`);
    assert.ok(reports[0]!.excerpt.includes(marker.slice(0, 6)), `excerpt at chunk size ${size}`);
  }
});

test('matcher: a literal starting in the previous chunk and ending after a large gap is still matched', () => {
  const matcher = new BoundedMatcher({ patterns: ['READY'] });
  assert.deepEqual(matcher.feed('stdout', Buffer.from('x'.repeat(60_000) + 'REA')), []);
  const reports = matcher.feed('stdout', Buffer.from('DY'));
  assert.equal(reports.length, 1);
  assert.equal(reports[0]!.pattern, 'READY');
});

test('matcher: one-shot never re-reports because unrelated output arrives', () => {
  const matcher = new BoundedMatcher({ patterns: ['READY'] });
  assert.equal(matcher.feed('stdout', Buffer.from('READY')).length, 1);
  assert.deepEqual(matcher.feed('stdout', Buffer.from('x'.repeat(100_000))), []);
  assert.deepEqual(matcher.feed('stdout', Buffer.from('ing\n')), []);
  assert.deepEqual(matcher.end('stdout'), []);
  // ... and a fresh one-shot occurrence on the other stream is independent.
  assert.equal(matcher.feed('stderr', Buffer.from('READY')).length, 1);
});

test('matcher: repeat mode does not re-report an old occurrence but does report a new one', () => {
  const matcher = new BoundedMatcher({ patterns: ['PING'], repeat: true, cooldownMs: 0 });
  assert.equal(matcher.feed('stdout', Buffer.from('PING')).length, 1);
  // The retained overlap ('ING') must not re-match after unrelated output.
  assert.deepEqual(matcher.feed('stdout', Buffer.from('x'.repeat(100_000) + 'ING')), []);
  assert.equal(matcher.feed('stdout', Buffer.from('PING')).length, 1);
  assert.deepEqual(matcher.end('stdout'), []);
});

test('matcher: repeat cooldown suppresses and counts occurrences inside a huge chunk', () => {
  let now = 0;
  const matcher = new BoundedMatcher({ patterns: ['PING'], repeat: true, cooldownMs: 1_000, now: () => now });
  const first = matcher.feed('stdout', Buffer.from('PING ' + 'x'.repeat(65_536) + 'PING PING'));
  assert.equal(first.length, 1);
  assert.equal(first[0]!.suppressedCount, 0);
  now = 500;
  assert.deepEqual(matcher.feed('stdout', Buffer.from('PING ' + 'x'.repeat(10_000) + 'PING')), []);
  now = 1_200;
  const later = matcher.feed('stdout', Buffer.from('PING'));
  assert.equal(later.length, 1);
  assert.equal(later[0]!.suppressedCount, 4);
  // Suppressed occurrences are never replayed later as a burst.
  assert.deepEqual(matcher.feed('stdout', Buffer.alloc(0)), []);
});

test('matcher: repeated literal occurrences are non-overlapping', () => {
  const aa = new BoundedMatcher({ patterns: ['aa'], repeat: true, cooldownMs: 0 });
  assert.equal(aa.feed('stdout', Buffer.from('aaaa')).length, 2);
  const aba = new BoundedMatcher({ patterns: ['aba'], repeat: true, cooldownMs: 0 });
  assert.equal(aba.feed('stdout', Buffer.from('ababa')).length, 1);
});

test('matcher: matching is case-sensitive and literal', () => {
  const matcher = new BoundedMatcher({ patterns: ['ready', 'a.b'] });
  assert.deepEqual(matcher.feed('stdout', Buffer.from('READY aXb')), []);
  const reports = [...matcher.feed('stdout', Buffer.from('ready a.b'))];
  assert.deepEqual(
    reports.map((r) => r.pattern),
    ['ready', 'a.b'],
  );
});

test('matcher: a 5 MiB single line keeps memory bounded and still reports the trailing marker', () => {
  const matcher = new BoundedMatcher({ patterns: ['END-MARK'] });
  const reports = matcher.feed(
    'stdout',
    Buffer.from('x'.repeat(5 * 1024 * 1024) + 'END-MARK'),
  );
  assert.equal(reports.length, 1);
  const report = reports[0]!;
  assert.equal(report.pattern, 'END-MARK');
  assert.equal(report.excerptTruncated, true);
  assert.ok(report.excerpt.endsWith('END-MARK'));
  assert.ok(report.excerpt.length <= 2 * 200 + 'END-MARK'.length);

  // White-box: the retained context and per-literal overlap stay bounded no
  // matter how large the single line was.
  const state = (
    matcher as unknown as {
      state: Map<string, { window: string; patterns: Array<{ tail: string }> }>;
    }
  ).state.get('stdout')!;
  assert.ok(state.window.length <= 8_192, `window ${state.window.length}`);
  assert.ok(state.patterns[0]!.tail.length <= 'END-MARK'.length - 1);
});

test('real process: a marker at the start of a 64 KiB write is delivered as a pattern event', async () => {
  const h = createHarness();
  try {
    const producer = path.join(h.root, 'producer.mjs');
    fs.writeFileSync(
      producer,
      "import fs from 'node:fs';\nfs.writeSync(1, Buffer.from('READY' + 'x'.repeat(65536)));\n",
    );
    const cap = captureHooks();
    const record = await h.manager.start(
      {
        id: 'large-marker',
        command: `${JSON.stringify(process.execPath)} ${JSON.stringify(producer)}`,
        cwd: h.root,
        jobDir: h.jobDir('large-marker'),
        patterns: ['READY'],
      },
      cap.hooks(),
    );
    const event = await cap.waitEvent((e) => e.kind === 'pattern' && e.pattern === 'READY', 3_000);
    assert.equal(event.stream, 'stdout');
    const terminal = await cap.waitTerminal(3_000);
    assert.equal(terminal.state, 'succeeded');
    const raw = fs.readFileSync(record.logs.stdout);
    assert.equal(raw.length, 65_541);
    assert.ok(raw.toString('utf8').startsWith('READY'));
    assert.equal(cap.events.filter((e) => e.kind === 'pattern').length, 1);
  } finally {
    await h.dispose();
  }
});

test('real process: READY is reported while the live job runs and the long pattern never appears', async () => {
  const h = createHarness();
  try {
    const cap = captureHooks();
    await h.manager.start(
      {
        id: 'mixed-lengths',
        command: 'printf "READY\\n"; sleep 30',
        cwd: h.root,
        jobDir: h.jobDir('mixed-lengths'),
        patterns: ['READY', LONG_ABSENT],
      },
      cap.hooks(),
    );
    const event = await cap.waitEvent((e) => e.kind === 'pattern', 2_000);
    assert.equal(event.pattern, 'READY');
    const [live] = await h.manager.inspect('mixed-lengths');
    assert.equal(live!.state, 'running', 'matching must never stop the job');
    assert.equal(cap.events.filter((e) => e.kind === 'pattern').length, 1);
  } finally {
    await h.dispose();
  }
});
