import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { BoundedMatcher } from '../src/runtime/matcher.ts';
import { readPreview } from '../src/runtime/files.ts';
import { createHarness } from './runtime-helpers.ts';

test('start validation rejects unsafe or unbounded input before any launch', async () => {
  const h = createHarness();
  try {
    const base = {
      command: 'true',
      cwd: h.root,
      jobDir: h.jobDir('valid'),
    };
    const reject = async (patch: Record<string, unknown>, code = 'invalid_request') => {
      await assert.rejects(
        h.manager.start({ ...base, id: 'valid', ...patch } as never, { onEvent() {} }),
        (err: { code?: string }) => err.code === code,
      );
    };

    await reject({ id: '../escape' });
    await reject({ id: 'x/y' });
    await reject({ id: 'ok', command: '' });
    await reject({ id: 'ok', patterns: [''] });
    await reject({ id: 'ok', patterns: Array.from({ length: 9 }, (_, i) => `p${i}`) });
    await reject({ id: 'ok', patterns: ['\u0436'.repeat(129)] }); // 258 UTF-8 bytes
    await reject({ id: 'ok', cooldownMs: 999 });
    await reject({ id: 'ok', timeoutMs: 0 });
    await reject({ id: 'ok', repeat: 'yes' });
    await reject({ id: 'ok', unknownField: 1 });
    await reject({ id: 'ok', cwd: path.join(h.root, 'missing-cwd') }, 'prelaunch_fs');
    await reject({ id: 'ok', jobDir: h.root }, 'invalid_request');
    const outside = path.join(h.root, 'outside');
    fs.mkdirSync(outside, { mode: 0o700 });
    await reject({ id: 'ok', jobDir: outside }, 'invalid_request');

    assert.deepEqual(await h.manager.inspect('valid'), []);
  } finally {
    await h.dispose();
  }
});

test('inspect validates its bounded options and never consumes records', async () => {
  const h = createHarness();
  try {
    await assert.rejects(h.manager.inspect(undefined, { tailLines: 201 }), (err: { code?: string }) => err.code === 'invalid_options');
    await assert.rejects(h.manager.inspect(undefined, { stream: 'stdin' as never }), (err: { code?: string }) => err.code === 'invalid_options');
    await assert.rejects(h.manager.inspect(undefined, { maxBytes: 0 }), (err: { code?: string }) => err.code === 'invalid_options');
    await assert.rejects(h.manager.inspect(undefined, { extra: true } as never), (err: { code?: string }) => err.code === 'invalid_options');
    assert.deepEqual(await h.manager.inspect(), []);
    assert.deepEqual(await h.manager.inspect('unknown-id'), []);
  } finally {
    await h.dispose();
  }
});

test('matcher: literal, never RegExp; one-shot per stream; overlap is non-overlapping', () => {
  const literal = new BoundedMatcher({ patterns: ['[0-9]+'] });
  assert.deepEqual(literal.feed('stdout', Buffer.from('123 456')), []);
  const matchedLiteral = [...literal.feed('stdout', Buffer.from('literal [0-9]+ here')), ...literal.end('stdout')];
  assert.equal(matchedLiteral.length, 1);
  assert.equal(matchedLiteral[0]!.pattern, '[0-9]+');

  const oneShot = new BoundedMatcher({ patterns: ['READY'] });
  assert.equal(oneShot.feed('stdout', Buffer.from('READY READY')).length, 1);
  assert.equal(oneShot.end('stdout').length, 0);
  assert.equal(oneShot.feed('stderr', Buffer.from('READY')).length, 1);

  const overlap = new BoundedMatcher({ patterns: ['aa'], repeat: true, cooldownMs: 0 });
  const reports = [...overlap.feed('stdout', Buffer.from('aaaa')), ...overlap.end('stdout')];
  assert.equal(reports.length, 2);
});

test('matcher: streaming UTF-8 at every chunk split and a literal split inside a codepoint', () => {
  const text = '\u043d\u0430\u0447\u0430\u043b\u043e-\u0433\u0430\u043c\u043c\u0430-€-\u043a\u043e\u043d\u0435\u0446';
  const bytes = Buffer.from(text, 'utf8');
  for (const size of [1, 2, 3, 5, 7, 13, 64]) {
    const matcher = new BoundedMatcher({ patterns: ['\u0433\u0430\u043c\u043c\u0430-€'] });
    const reports = [];
    for (let off = 0; off < bytes.length; off += size) reports.push(...matcher.feed('stdout', bytes.subarray(off, off + size)));
    reports.push(...matcher.end('stdout'));
    assert.equal(reports.length, 1, `chunk size ${size}`);
    assert.equal(reports[0]!.pattern, '\u0433\u0430\u043c\u043c\u0430-€');
  }
});

test('matcher: repeat cooldown counts suppressions and never replays them', () => {
  let now = 0;
  const matcher = new BoundedMatcher({ patterns: ['PING'], repeat: true, cooldownMs: 1000, now: () => now });
  const first = matcher.feed('stdout', Buffer.from('PING'));
  assert.equal(first.length, 1);
  assert.equal(first[0]!.suppressedCount, 0);
  now = 10;
  assert.equal(matcher.feed('stdout', Buffer.from('PING PING')).length, 0);
  now = 1000;
  const second = matcher.feed('stdout', Buffer.from('PING'));
  assert.equal(second.length, 1);
  assert.equal(second[0]!.suppressedCount, 2);
  // Suppressed occurrences are not replayed later as a burst.
  assert.equal(matcher.feed('stdout', Buffer.alloc(0)).length, 0);
});

test('matcher: a long single line stays bounded and still matches at the end', () => {
  const matcher = new BoundedMatcher({ patterns: ['END-MARK'] });
  const chunk = Buffer.alloc(8192, 0x78); // 'x'
  const reports = [];
  for (let i = 0; i < 640; i += 1) reports.push(...matcher.feed('stdout', chunk)); // 5 MiB
  reports.push(...matcher.feed('stdout', Buffer.from('END-MARK')), ...matcher.end('stdout'));
  assert.equal(reports.length, 1);
  const report = reports[0]!;
  assert.equal(report.pattern, 'END-MARK');
  assert.equal(report.excerptTruncated, true);
  assert.ok(report.excerpt.length <= 200 + 'END-MARK'.length + 200);
  assert.ok(report.excerpt.endsWith('END-MARK'));
});

test('previews are bounded from the file end and sanitize terminal controls', async () => {
  const h = createHarness();
  try {
    const file = path.join(h.root, 'preview.log');
    const lines = Array.from({ length: 500 }, (_, i) => `line-${i}-${'\u0436'.repeat(40)}`);
    fs.writeFileSync(file, `\u001b[31mfirst\u001b[0m\n${lines.join('\n')}\n`);
    const preview = readPreview(file, 200, 4096);
    assert.equal(preview.truncated, true);
    assert.ok(preview.text.includes('line-499'));
    assert.ok(!preview.text.includes('\u001b'));
    assert.ok(Buffer.byteLength(preview.text, 'utf8') <= 4096);

    const single = path.join(h.root, 'single.log');
    fs.writeFileSync(single, `${'x'.repeat(20 * 1024)}TAIL`);
    const tail = readPreview(single, 200, 1024);
    assert.ok(tail.truncated);
    assert.ok(tail.text.endsWith('TAIL'));
    assert.ok(Buffer.byteLength(tail.text, 'utf8') <= 1024);
  } finally {
    await h.dispose();
  }
});
