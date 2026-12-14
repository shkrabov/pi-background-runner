import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import type {
  ExtensionAPI,
  ExtensionToolContext,
} from '@earendil-works/pi-coding-agent';
import factory from '../src/index.ts';

interface FakeRegistration {
  registered: Array<Record<string, unknown>>;
  listeners: Map<string, Array<(...args: unknown[]) => unknown>>;
  sent: unknown[];
  other: string[];
}

function makePi(): FakeRegistration & { pi: ExtensionAPI } {
  const registered: Array<Record<string, unknown>> = [];
  const listeners = new Map<string, Array<(...args: unknown[]) => unknown>>();
  const sent: unknown[] = [];
  const other: string[] = [];
  const pi = {
    registerTool(tool: Record<string, unknown>) {
      registered.push(tool);
    },
    on(event: string, handler: (...args: unknown[]) => unknown) {
      listeners.set(event, [...(listeners.get(event) ?? []), handler]);
      return () => undefined;
    },
    sendMessage(message: unknown, options?: unknown) {
      sent.push({ message, options });
    },
    registerCommand() {
      other.push('registerCommand');
    },
    registerShortcut() {
      other.push('registerShortcut');
    },
    registerFlag() {
      other.push('registerFlag');
    },
    registerProvider() {
      other.push('registerProvider');
    },
    setActiveTools() {
      other.push('setActiveTools');
    },
    appendEntry() {
      other.push('appendEntry');
    },
  };
  return {
    pi: pi as unknown as ExtensionAPI,
    registered,
    listeners,
    sent,
    other,
  };
}

function makeCtx() {
  const branch = [
    {
      type: 'message',
      id: 'entry-a1',
      parentId: null,
      timestamp: '2026-01-01T00:00:00.000Z',
      message: {
        role: 'assistant',
        content: [{ type: 'toolCall', id: 'call-1', name: 'process_start', arguments: {} }],
        timestamp: 1,
      },
    },
  ];
  return {
    cwd: '/work',
    ui: {
      notify() {},
      setStatus() {},
      setWidget() {},
    },
    mode: 'print',
    hasUI: false,
    sessionManager: {
      getSessionId: () => 'session-1',
      getBranch: () => branch,
      getEntries: () => branch,
      getLeafId: () => 'entry-a1',
      getSessionFile: () => undefined,
    },
    isIdle: () => false,
    hasPendingMessages: () => false,
    isProjectTrusted: () => false,
    signal: undefined,
    abort() {},
    shutdown() {},
    getContextUsage: () => undefined,
    compact() {},
    getSystemPrompt: () => 'system prompt',
  } as unknown as ExtensionToolContext;
}

test('factory registers four tools, observation listeners and no discovery I/O', async (t) => {
  const agentDir = await mkdtemp(path.join(os.tmpdir(), 'pi-adapter-discovery-'));
  const previous = process.env.PI_CODING_AGENT_DIR;
  process.env.PI_CODING_AGENT_DIR = agentDir;
  t.after(async () => {
    if (previous === undefined) delete process.env.PI_CODING_AGENT_DIR;
    else process.env.PI_CODING_AGENT_DIR = previous;
    await rm(agentDir, { recursive: true, force: true });
  });

  const fake = makePi();
  factory(fake.pi);

  assert.deepEqual(
    fake.registered.map((tool) => tool.name),
    ['process_start', 'process_wait', 'process_inspect', 'process_stop', 'process_unwatch'],
  );
  for (const tool of fake.registered) {
    assert.equal(typeof tool.description, 'string');
    assert.ok((tool.description as string).length > 0);
    assert.equal(typeof tool.parameters, 'object');
    assert.equal(typeof tool.outputSchema, 'object');
    assert.equal(typeof tool.execute, 'function');
    assert.equal(typeof tool.promptSnippet, 'string');
  }
  // No global prompt/section/provider/context mutation is registered.
  assert.deepEqual(
    [...fake.listeners.keys()].sort(),
    [
      'agent_before_settle',
      'agent_settled',
      'before_agent_start',
      'input',
      'session_compact',
      'session_shutdown',
      'session_start',
      'session_tree',
      'tool_result',
    ],
  );
  for (const forbidden of [
    'context',
    'context_with_system',
    'before_provider_request',
    'before_provider_headers',
    'instrument',
  ]) {
    assert.equal(fake.listeners.has(forbidden), false, forbidden);
  }
  assert.deepEqual(fake.other, []);
  assert.deepEqual(await readdir(agentDir), [], 'discovery must not write state');

  const ctx = makeCtx();
  fake.listeners.get('session_start')?.[0]({ type: 'session_start', reason: 'startup' }, ctx);
  // Retention begins on session_start, never discovery.
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(await readdir(agentDir), ['process-jobs']);

  const observer = fake.listeners.get('before_agent_start')?.[0];
  assert.ok(observer);
  const returned = await observer({
    type: 'before_agent_start',
    messageType: 'user',
    prompt: 'hello',
    systemPrompt: 'system prompt',
  }, ctx);
  assert.equal(returned, undefined, 'observer must not mutate the system prompt');
  assert.deepEqual(fake.sent, [], 'observer must not inject a message');
  await fake.listeners.get('session_shutdown')?.[0]({ reason: 'quit' }, ctx);
  assert.deepEqual(await readdir(agentDir), ['process-jobs']);
});

test('registered tool definitions declare outputSchema and compact prompt metadata', async (t) => {
  const agentDir = await mkdtemp(path.join(os.tmpdir(), 'pi-adapter-discovery-'));
  const previous = process.env.PI_CODING_AGENT_DIR;
  process.env.PI_CODING_AGENT_DIR = agentDir;
  t.after(async () => {
    if (previous === undefined) delete process.env.PI_CODING_AGENT_DIR;
    else process.env.PI_CODING_AGENT_DIR = previous;
    await rm(agentDir, { recursive: true, force: true });
  });
  const fake = makePi();
  factory(fake.pi);
  const byName = new Map(fake.registered.map((tool) => [tool.name, tool]));
  const start = byName.get('process_start') as Record<string, unknown>;
  const inspect = byName.get('process_inspect') as Record<string, unknown>;
  const stop = byName.get('process_stop') as Record<string, unknown>;
  const schema = (tool: Record<string, unknown>) => tool.outputSchema as {
    type?: string;
    properties?: Record<string, unknown>;
  };
  for (const tool of [start, inspect, stop]) {
    const output = schema(tool);
    assert.equal(output.type, 'object');
    for (const field of ['ok', 'operation', 'job', 'jobs', 'preview', 'notifications', 'error']) {
      assert.ok(output.properties?.[field], `missing output property ${field}`);
    }
  }
  // One short guideline about independent work vs foreground is enough.
  assert.deepEqual(start.promptGuidelines, [
    'Use process_start for work that can continue across turns; use foreground bash for quick commands or immediate dependencies.',
  ]);
  const totalChars = [start, inspect, stop].reduce(
    (sum, tool) =>
      sum +
      String(tool.description).length +
      String(tool.promptSnippet).length +
      ((tool.promptGuidelines as string[] | undefined) ?? []).join(' ').length,
    0,
  );
  // ~4 chars/token: keep the registered contract far below the 1000-token target.
  assert.ok(totalChars < 4000, `contract is too large: ${totalChars} chars`);
});
