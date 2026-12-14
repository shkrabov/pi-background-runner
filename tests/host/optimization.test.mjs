import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile, writeFile, rm } from 'node:fs/promises';
import path from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { createHostFixture, call, eventually, textParts } from './fixture.mjs';

let sequence = 0;
async function invoke(h, name, args) {
  const id = `opt-${++sequence}`;
  h.provider.plan({ content: [call(name, args, id)] });
  await h.human(`offline ${id}`); await h.idle();
  const result = h.toolResults(name).find((r) => r.toolCallId === id);
  assert(result); assert.equal(result.isError, false, textParts(result));
  return result;
}

test('actual SDK: 140 sequential launches, cache eviction/archive inspect, compact receipt and native row rendering', async (t) => {
  const h = await createHostFixture({ label: 'optimization' }); t.after(() => h.dispose());
  let first;
  for (let i = 0; i < 140; i++) {
    const result = await invoke(h, 'process_start', { command: 'printf optimization', wake_on: [], label: 'Regression server 世界' });
    first ??= result;
    const job = result.details.job;
    await eventually(async () => {
      try { return JSON.parse(await readFile(path.join(job.jobDir, 'settled.json'), 'utf8')).id === job.id; } catch { return false; }
    });
  }
  const list = await invoke(h, 'process_inspect', {});
  assert.equal(list.details.jobs.length, 16);
  const archived = await invoke(h, 'process_inspect', { id: first.details.job.id, tail_lines: 2 });
  assert.equal(archived.details.job.historical, true);
  assert.equal(archived.details.job.controlAvailable, false);
  assert.equal(archived.details.preview.stdout, 'optimization');
  const receipt = textParts(first);
  assert(receipt.includes(first.details.job.stdoutPath)); assert(receipt.includes(first.details.job.stderrPath));
  assert(!receipt.includes('command:')); assert(!receipt.includes('capture:'));
  t.diagnostic(`real_start_receipt=${JSON.stringify(receipt)}`);
  t.diagnostic(`real_start_structured=${JSON.stringify(first.details)}`);

  // Use the installed host's REAL tool-row component, not a mock renderer API.
  const hostRoot = path.dirname(fileURLToPath(import.meta.resolve('@earendil-works/pi-coding-agent')));
  const { ToolExecutionComponent } = await import(pathToFileURL(path.join(hostRoot, 'modes/interactive/components/tool-execution.js')));
  const { initTheme, setTheme } = await import(pathToFileURL(path.join(hostRoot, 'modes/interactive/theme/theme.js')));
  const { visibleWidth } = await import('@earendil-works/pi-tui');
  initTheme('dark', false);
  const definition = h.resourceLoader.getExtensions().extensions.flatMap((e) => [...e.tools.values()]).find((tool) => tool.definition.name === 'process_start').definition;
  assert.equal(typeof definition.renderCall, 'function'); assert.equal(typeof definition.renderResult, 'function');
  const row = new ToolExecutionComponent('process_start', 'render-opt', { command: 'printf optimization', label: 'Regression server 世界' }, { outputPad: 1 }, definition, { requestRender() {} }, h.cwd);
  row.setArgsComplete(); row.markExecutionStarted(); row.updateResult({ ...first, isError: false, durationMs: 42 });
  for (const theme of ['dark', 'light']) {
    assert.equal(setTheme(theme, false).success, true); row.invalidate();
    for (const expanded of [false, true]) {
      row.setExpanded(expanded);
      for (const width of [24, 80, 120]) {
        const lines = row.render(width);
        assert(lines.every((line) => visibleWidth(line) <= width), `overflow ${width}: ${JSON.stringify(lines)}`);
        const plain = lines.join('\n').replace(/\x1b\[[0-9;]*m/g, '');
        if (width === 120) {
          assert(plain.includes('process · start')); assert(plain.includes('Regression server 世界'));
          assert.equal(plain.includes('command:'), expanded);
          if (expanded) { assert(plain.includes('deadline:')); assert(plain.includes('stdout:')); }
          else assert(lines.length <= 6, 'collapsed native card stays compact');
        }
      }
    }
  }
  t.diagnostic('native row: dark/light × collapsed/expanded × 24/80/120 columns, actual Pi ToolExecutionComponent');
});

test('actual lifecycle: trusted global config controls concurrency, retention expires bundle and inspect returns no links', async (t) => {
  const configFile = path.join(process.env.PI_CODING_AGENT_DIR, 'processes-local.json');
  await writeFile(configFile, JSON.stringify({ maxRunning: 1 }));
  t.after(() => rm(configFile, { force: true }));
  const h = await createHostFixture({ label: 'retention-config' }); t.after(() => h.dispose());
  const first = await invoke(h, 'process_start', { command: 'sleep 30', wake_on: [] });
  const id = `opt-${++sequence}`;
  h.provider.plan({ content: [call('process_start', { command: 'true', wake_on: [] }, id)] });
  await h.human('exceed configured concurrency'); await h.idle();
  const refused = h.toolResults('process_start').find((r) => r.toolCallId === id);
  assert.equal(refused.isError, true); assert.equal(refused.details.error.code, 'capacity');
  await invoke(h, 'process_stop', { id: first.details.job.id });
  const job = first.details.job;
  await eventually(async () => { try { await readFile(path.join(job.jobDir, 'settled.json')); return true; } catch { return false; } });
  const file = path.join(job.jobDir, 'meta.json'), meta = JSON.parse(await readFile(file, 'utf8'));
  meta.endedAt = Date.now() - 8 * 86400000; await writeFile(file, JSON.stringify(meta));
  await h.reload(); // Real session_start runs the production retention sweep.
  await eventually(async () => { try { await readFile(file); return false; } catch (e) { return e.code === 'ENOENT'; } });
  const inspectId = `opt-${++sequence}`;
  h.provider.plan({ content: [call('process_inspect', { id: job.id }, inspectId)] });
  await h.human('inspect expired job'); await h.idle();
  const expired = h.toolResults('process_inspect').find((r) => r.toolCallId === inspectId);
  assert.equal(expired.isError, true); assert.equal(expired.details.error.code, 'not_found');
  assert.equal(expired.details.job, undefined); assert(!textParts(expired).includes('stdout:'));
});
