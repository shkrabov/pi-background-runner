/**
 * Boundary regressions at the adapter/delivery seam: whether an event may arm
 * an automatic wake is decided by its arrival, never by how long its durable
 * append happens to take.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import type { ExtensionAPI, ExtensionToolContext } from '@earendil-works/pi-coding-agent';
import { createProcessHost, type ProcessHost } from '../src/adapter.ts';
import { NOTIFICATION_CUSTOM_TYPE, createDeliveryModule } from '../src/delivery.ts';
import type { OutboxStore } from '../src/delivery-contract.ts';
import { FileOutboxStore } from '../src/outbox.ts';
import type {
  InspectedJob,
  JobEvent,
  JobRecord,
  ManagerOptions,
  ProcessManager,
  StartHooks,
  StartRequest,
} from '../src/runtime/types.ts';

// --------------------------------------------------------------- fixtures

/** Holds the next outbox append until the test releases it. */
function makeGate() {
  let open: () => void = () => undefined;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  const gate = {
    enabled: false,
    entered: false,
    release: () => open(),
    async waitEntered() {
      await waitFor(() => gate.entered, 'the held outbox append');
    },
    pass() {
      gate.entered = true;
      gate.enabled = false;
      return opened;
    },
  };
  return gate;
}

async function waitFor(check: () => boolean, description: string): Promise<void> {
  const deadline = Date.now() + 3000;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

function makeRecord(options: ManagerOptions, request: StartRequest): JobRecord {
  return {
    id: request.id,
    runtimeId: options.runtimeId,
    sessionId: options.sessionId,
    command: request.command,
    cwd: request.cwd,
    acceptedAt: 1000,
    startedAt: 1000,
    endedAt: null,
    deadlineAt: null,
    state: 'running',
    exitCode: null,
    signal: null,
    cause: null,
    pid: 4242,
    pgid: 4242,
    logs: {
      stdout: path.join(request.jobDir, 'stdout.log'),
      stderr: path.join(request.jobDir, 'stderr.log'),
    },
    capture: {
      transport: 'pipe',
      status: 'complete',
      bytes: { stdout: 7, stderr: 0 },
      discarded: { stdout: 0, stderr: 0 },
      diagnostics: [],
    },
    cleanup: { status: 'not_needed' },
    crashCleanup: 'armed',
    control: { available: true },
    pendingEvents: 0,
  };
}

function makeManager(): {
  state: { options?: ManagerOptions; starts: Array<{ request: StartRequest; hooks: StartHooks }> };
  factory: (options: ManagerOptions) => ProcessManager;
} {
  const state: { options?: ManagerOptions; starts: Array<{ request: StartRequest; hooks: StartHooks }> } = {
    starts: [],
  };
  const factory = (options: ManagerOptions): ProcessManager => {
    state.options = options;
    return {
      async start(request, hooks) {
        state.starts.push({ request, hooks });
        return makeRecord(options, request);
      },
      async inspect(id?: string): Promise<InspectedJob[]> {
        return state.starts
          .map((started) => makeRecord(options, started.request))
          .filter((record) => id === undefined || record.id === id);
      },
      async stop(id: string) {
        const started = state.starts.find((candidate) => candidate.request.id === id);
        if (!started) throw new Error(`unknown job ${id}`);
        return {
          ...makeRecord(options, started.request),
          state: 'stopped' as const,
          cause: 'stop' as const,
          endedAt: 2000,
          cleanup: { status: 'complete' as const },
        };
      },
      async shutdown() {
        return { ms: 0, jobs: [] };
      },
    };
  };
  return { state, factory };
}

function makeCtx() {
  const state = { idle: false };
  const branch: unknown[] = [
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
  const ctx = {
    cwd: '/work',
    ui: { notify() {}, setStatus() {}, setWidget() {} },
    mode: 'print',
    hasUI: false,
    sessionManager: {
      getSessionId: () => 'session-1',
      getBranch: () => branch,
      getEntries: () => branch,
      getLeafId: () => 'entry-a1',
      getSessionFile: () => undefined,
    },
    isIdle: () => state.idle,
    hasPendingMessages: () => false,
    isProjectTrusted: () => false,
    signal: undefined,
    abort() {},
    shutdown() {},
    getContextUsage: () => undefined,
    compact() {},
    getSystemPrompt: () => 'system prompt',
  } as unknown as ExtensionToolContext;
  return { ctx, state, branch };
}

interface Environment {
  host: ProcessHost;
  manager: { options?: ManagerOptions; starts: Array<{ request: StartRequest; hooks: StartHooks }> };
  store: FileOutboxStore;
  gate: ReturnType<typeof makeGate>;
  state: { idle: boolean };
  ctx: ExtensionToolContext;
  sent: Array<{ details?: { eventIds?: string[]; triggerTurn?: boolean } }>;
  errors: unknown[];
}

async function makeEnv(t: { after(fn: () => Promise<void> | void): void }): Promise<Environment> {
  const stateRoot = await mkdtemp(path.join(os.tmpdir(), 'pi-adapter-boundary-'));
  const manager = makeManager();
  const gate = makeGate();
  const pipe = makeCtx();
  const outboxDir = path.join(stateRoot, 'process-jobs', 'session-1', 'rt-1');
  const store = new FileOutboxStore(outboxDir);
  const outbox: OutboxStore = {
    list: () => store.list(),
    updateEvidence: (eventId, evidence) => store.updateEvidence(eventId, evidence),
    async append(event) {
      if (gate.enabled) await gate.pass();
      return store.append(event);
    },
  };
  const sent: Environment['sent'] = [];
  const errors: unknown[] = [];
  const pi = {
    getActiveTools: () => ['bash'],
    getAllTools: () => [{ name: 'bash', sourceInfo: { source: 'builtin', path: 'builtin:bash' } }],
    registerTool() {},
    on() {
      return () => undefined;
    },
    sendMessage(message: { details?: { eventIds?: string[]; triggerTurn?: boolean } }) {
      sent.push(message);
      pipe.branch.push({
        type: 'custom_message',
        id: `receipt-${sent.length}`,
        parentId: null,
        timestamp: '2026-01-01T00:00:00.000Z',
        customType: NOTIFICATION_CUSTOM_TYPE,
        details: message.details,
      });
    },
  } as unknown as ExtensionAPI;
  const host = createProcessHost({
    pi,
    loadManager: async () => manager.factory,
    createDelivery: (options) => createDeliveryModule({ ...options, outputCooldownMs: 0 }),
    createOutbox: () => outbox,
    stateRoot,
    now: () => Date.now(),
    newRuntimeId: () => 'rt-1',
    newJobId: () => 'job-1',
    onError: (error) => errors.push(error),
    shutdownTimeoutMs: 500,
  });
  t.after(async () => {
    await host.dispose();
    await rm(stateRoot, { recursive: true, force: true });
  });
  return {
    host,
    manager: manager.state,
    store,
    gate,
    state: pipe.state,
    ctx: pipe.ctx,
    sent,
    errors,
  };
}

function callInfo(ctx: ExtensionToolContext) {
  return { toolCallId: 'call-1', signal: undefined, ctx };
}

function patternEvent(record: JobRecord, id: string, text = 'READY'): JobEvent {
  return {
    id,
    jobId: record.id,
    kind: 'pattern',
    at: 1500,
    stream: 'stdout',
    pattern: text,
    excerpt: text,
    record,
  };
}

async function setup(t: { after(fn: () => Promise<void> | void): void }) {
  const env = await makeEnv(t);
  env.host.sessionStart({}, env.ctx);
  await env.host.start({ command: 'server', patterns: ['READY', 'DONE'] }, callInfo(env.ctx));
  const started = env.manager.starts[0];
  assert.ok(started);
  const record = makeRecord(env.manager.options!, started.request);
  return { env, started, record };
}

function notifiedRun(env: Environment): void {
  env.host.beforeAgentStart(
    { messageType: 'custom', message: { customType: NOTIFICATION_CUSTOM_TYPE } },
    env.ctx,
  );
}

function humanRun(env: Environment): void {
  env.host.input({ source: 'interactive' }, env.ctx);
  env.host.beforeAgentStart({ messageType: 'user', prompt: 'continue' }, env.ctx);
}

// ------------------------------------------------------------------ tests

test('an independent event pending a slow append during an own run wakes after verified settle', async (t) => {
  const { env, started, record } = await setup(t);

  // A genuinely idle external event still wakes exactly once.
  env.state.idle = true;
  started.hooks.onEvent(patternEvent(record, 'evt-ready', 'READY'));
  await waitFor(() => env.sent.length === 1, 'the first external wake');
  assert.deepEqual(env.sent[0].details?.eventIds, ['evt-ready']);
  assert.equal(env.sent[0].details?.triggerTurn, true);

  // The notification-initiated run starts, and an event arrives inside it
  // while its durable append is held.
  env.gate.enabled = true;
  env.state.idle = false;
  notifiedRun(env);
  started.hooks.onEvent(patternEvent(record, 'evt-done', 'DONE'));
  await env.gate.waitEntered();

  // The settle reconciles the previous batch and waits for the durable append.
  env.host.agentBeforeSettle({ outcome: 'completed' }, env.ctx);
  env.state.idle = true;
  const settling = env.host.agentSettled({ aborted: false }, env.ctx);
  env.gate.release();
  await settling;
  await waitFor(() => env.sent.length === 2, 'independent follow-up after owned run');
  const retained = (await env.store.list()).find((row) => row.event.id === 'evt-done');
  assert.ok(retained, 'the late event is persisted before wake');
  assert.equal(retained.evidence.retired, undefined);
  assert.deepEqual(env.sent[1].details?.eventIds, ['evt-done']);
});

test('an event persisted during a busy external run flushes at that run settle', async (t) => {
  const { env, started, record } = await setup(t);

  env.state.idle = false;
  started.hooks.onEvent(patternEvent(record, 'evt-busy', 'READY'));
  // The record becomes durable while the host is still busy.
  for (let attempt = 0; attempt < 200 && (await env.store.list()).length === 0; attempt += 1) {
    await sleep(5);
  }
  assert.equal((await env.store.list()).length, 1);
  assert.equal(env.sent.length, 0, 'a busy host is never steered');

  env.state.idle = true;
  await env.host.agentSettled({ aborted: false }, env.ctx);
  await waitFor(() => env.sent.length === 1, 'the external settle flush');
  assert.deepEqual(env.sent[0].details?.eventIds, ['evt-busy']);
});

test('a fresh idle external event after an own settle still wakes', async (t) => {
  const { env, started, record } = await setup(t);

  env.state.idle = false;
  notifiedRun(env);
  env.state.idle = true;
  await env.host.agentSettled({ aborted: false }, env.ctx);
  assert.equal(env.sent.length, 0);

  started.hooks.onEvent(patternEvent(record, 'evt-later', 'READY'));
  await waitFor(() => env.sent.length === 1, 'the fresh external wake');
  assert.deepEqual(env.sent[0].details?.eventIds, ['evt-later']);
});
