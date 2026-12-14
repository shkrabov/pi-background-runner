import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, stat, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import type { ExtensionAPI, ExtensionToolContext } from '@earendil-works/pi-coding-agent';
import {
  createProcessHost,
  toProcessEvent,
  type ProcessHost,
} from '../src/adapter.ts';
import { NOTIFICATION_CUSTOM_TYPE } from '../src/delivery.ts';
import type {
  DeliveryModule,
  Evidence,
  ProcessEvent,
} from '../src/delivery-contract.ts';
import { createProcessToolDefinitions } from '../src/tools.ts';
import type {
  CleanupStatus,
  JobEvent,
  JobRecord,
  ManagerOptions,
  ProcessManager,
  StartHooks,
  StartRequest,
} from '../src/runtime/types.ts';

// --------------------------------------------------------------- fixtures

interface FakeManagerState {
  options?: ManagerOptions;
  starts: Array<{ request: StartRequest; hooks: StartHooks }>;
  stops: string[];
  inspections: Array<{ id?: string; options?: unknown }>;
  shutdown: number;
  startError: unknown;
  stopError: unknown;
  cleanup: CleanupStatus;
  tail: { stdout: string; stderr: string };
}

interface FakeDeliveryLog {
  records: ProcessEvent[];
  stored: Map<string, { event: ProcessEvent; evidence: Evidence }>;
  humanInput: string[];
  settled: Array<{ aborted: boolean; notificationInitiatedRun: boolean }>;
  safeIdle: string[];
  branchChanged: number;
  intentionalStop: string[];
  dispose: number;
  failRecord: Error | undefined;
}

function makeRecord(options: ManagerOptions, request: StartRequest): JobRecord {
  return {
    id: request.id,
    runtimeId: options.runtimeId,
    sessionId: options.sessionId,
    command: request.command,
    cwd: request.cwd,
    ...(request.label === undefined ? {} : { label: request.label }),
    acceptedAt: 1000,
    startedAt: 1000,
    endedAt: null,
    deadlineAt: request.timeoutMs === undefined ? null : 1000 + request.timeoutMs,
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
      bytes: { stdout: 5, stderr: 0 },
      discarded: { stdout: 0, stderr: 0 },
      diagnostics: [],
    },
    cleanup: { status: 'not_needed' },
    crashCleanup: 'armed',
    control: { available: true },
    pendingEvents: 0,
  };
}

function makeFakeManager(order: string[]): { state: FakeManagerState; factory: ManagerFactoryForTest } {
  const state: FakeManagerState = {
    starts: [],
    stops: [],
    inspections: [],
    shutdown: 0,
    startError: undefined,
    stopError: undefined,
    cleanup: 'complete',
    tail: { stdout: 'READY\nline2\n', stderr: '' },
  };
  const factory: ManagerFactoryForTest = (options) => {
    state.options = options;
    const manager: ProcessManager = {
      async start(request, hooks) {
        if (state.startError) {
          if ((state.startError as {code?: string}).code === 'cleanup_unverified') state.starts.push({ request, hooks });
          throw state.startError;
        }
        const record = makeRecord(options, request);
        state.starts.push({ request, hooks });
        return record;
      },
      async inspect(id, inspectOptions) {
        state.inspections.push({ id, options: inspectOptions });
        const records = state.starts
          .map((started) => makeRecord(options, started.request))
          .filter((record) => id === undefined || record.id === id);
        if (inspectOptions?.tailLines) {
          return records.map((record) => ({
            ...record,
            preview: {
              stdout: state.tail.stdout,
              stderr: state.tail.stderr,
              truncated: false,
            },
          }));
        }
        return records;
      },
      async stop(id) {
        state.stops.push(id);
        order.push(`stop:${id}`);
        if (state.stopError) throw state.stopError;
        const started = state.starts.find((candidate) => candidate.request.id === id);
        if (!started) {
          throw Object.assign(new Error(`unknown job ${id}`), { code: 'unknown_job' });
        }
        const record: JobRecord = {
          ...makeRecord(options, started.request),
          state: 'stopped',
          cause: 'stop',
          endedAt: 2000,
          cleanup: { status: state.cleanup },
        };
        started.hooks.onEvent({
          id: `ev-terminal-${id}`,
          jobId: id,
          kind: 'terminal',
          at: 2000,
          record,
        });
        return record;
      },
      async shutdown() {
        state.shutdown += 1;
        order.push('shutdown');
        return { ms: 0, jobs: [] };
      },
    };
    return manager;
  };
  return { state, factory };
}

type ManagerFactoryForTest = (options: ManagerOptions) => ProcessManager;

function makeFakeDelivery(order: string[]): { module: DeliveryModule; log: FakeDeliveryLog } {
  const log: FakeDeliveryLog = {
    records: [],
    stored: new Map(),
    humanInput: [],
    settled: [],
    safeIdle: [],
    branchChanged: 0,
    intentionalStop: [],
    dispose: 0,
    failRecord: undefined,
  };
  const module: DeliveryModule = {
    async record(event) {
      if (log.failRecord) throw log.failRecord;
      if (!log.stored.has(event.id)) {
        log.stored.set(event.id, {
          event,
          evidence: { eventId: event.id, recordedAt: 0, attempts: [] },
        });
      }
      log.records.push(event);
    },
    humanInput(source) {
      log.humanInput.push(source);
    },
    settled(event) {
      log.settled.push({ ...event });
    },
    async safeIdle(reason) {
      log.safeIdle.push(reason);
    },
    async branchChanged() {
      log.branchChanged += 1;
    },
    async intentionalStop(jobId) {
      log.intentionalStop.push(jobId);
      order.push(`retire:${jobId}`);
      for (const record of log.stored.values()) {
        if (
          record.event.jobId === jobId &&
          record.evidence.accepted === undefined &&
          record.evidence.retired === undefined
        ) {
          record.evidence.retired = 'intentional-stop';
        }
      }
    },
    async inspect(jobId) {
      return [...log.stored.values()]
        .filter((record) => jobId === undefined || record.event.jobId === jobId)
        .map((record) => ({
          ...record.evidence,
          attempts: [...record.evidence.attempts],
        }));
    },
    async dispose() {
      log.dispose += 1;
      order.push('dispose');
    },
  };
  return { module, log };
}

function assistantEntry(id: string, toolCallIds: string[]) {
  return {
    type: 'message',
    id,
    parentId: null,
    timestamp: '2026-01-01T00:00:00.000Z',
    message: {
      role: 'assistant',
      content: toolCallIds.map((callId) => ({
        type: 'toolCall',
        id: callId,
        name: 'process_start',
        arguments: {},
      })),
      timestamp: 1,
    },
  };
}

function makeCtx(
  options: { sessionId?: string; toolCallIds?: string[]; idle?: boolean; entryId?: string } = {},
) {
  const state = {
    idle: options.idle ?? false,
    pending: false,
    sessionId: options.sessionId ?? 'session-1',
  };
  const branch = [
    assistantEntry(options.entryId ?? 'entry-a1', options.toolCallIds ?? ['call-1', 'call-2']),
  ];
  const ctx = {
    cwd: '/work',
    ui: { notify() {}, setStatus() {}, setWidget() {} },
    mode: 'print',
    hasUI: false,
    sessionManager: {
      getSessionId: () => state.sessionId,
      getBranch: () => branch,
      getEntries: () => branch,
      getLeafId: () => 'entry-a1',
      getSessionFile: () => undefined,
    },
    isIdle: () => state.idle,
    hasPendingMessages: () => state.pending,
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
  manager: FakeManagerState;
  deliveries: Array<{ module: DeliveryModule; log: FakeDeliveryLog }>;
  timers: Array<() => void>;
  errors: unknown[];
  stateRoot: string;
  order: string[];
  sent: unknown[];
}

async function makeEnv(
  t: { after(fn: () => Promise<void> | void): void },
  options: { trustRpc?: boolean } = {},
): Promise<Environment> {
  const stateRoot = await mkdtemp(path.join(os.tmpdir(), 'pi-adapter-policy-'));
  t.after(async () => {
    await rm(stateRoot, { recursive: true, force: true });
  });
  const order: string[] = [];
  const manager = makeFakeManager(order);
  const deliveries: Environment['deliveries'] = [];
  const timers: Array<() => void> = [];
  const errors: unknown[] = [];
  const sent: unknown[] = [];
  let runtimeCount = 0;
  let jobCount = 0;
  const pi = {
    getActiveTools: () => ['bash'],
    getAllTools: () => [{ name: 'bash', sourceInfo: { source: 'builtin', path: 'builtin:bash' } }],
    registerTool() {},
    on() {
      return () => undefined;
    },
    sendMessage(message: unknown, sendOptions?: unknown) {
      sent.push({ message, options: sendOptions });
    },
  } as unknown as ExtensionAPI;
  const host = createProcessHost({
    pi,
    loadManager: async () => manager.factory,
    createDelivery: () => {
      const delivery = makeFakeDelivery(order);
      deliveries.push(delivery);
      return delivery.module;
    },
    createOutbox: () => ({
      async append() {},
      async list() {
        return [];
      },
      async updateEvidence() {},
    }),
    stateRoot,
    now: () => 1000,
    newRuntimeId: () => `rt-${++runtimeCount}`,
    newJobId: () => `job-${++jobCount}`,
    setTimer: (callback) => {
      timers.push(callback);
      return callback;
    },
    clearTimer: (handle) => {
      const index = timers.indexOf(handle as () => void);
      if (index >= 0) timers.splice(index, 1);
    },
    onError: (error) => errors.push(error),
    trustRpc: options.trustRpc === true,
    shutdownTimeoutMs: 500,
  });
  return { host, manager: manager.state, deliveries, timers, errors, stateRoot, order, sent };
}

function callInfo(ctx: ExtensionToolContext, toolCallId = 'call-1') {
  return { toolCallId, signal: undefined, ctx };
}

async function eventually(check: () => boolean, description: string): Promise<void> {
  const deadline = Date.now() + 2000;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function patternEvent(record: JobRecord, text = 'READY'): JobEvent {
  return {
    id: `ev-pattern-${record.id}-${Math.random().toString(36).slice(2, 6)}`,
    jobId: record.id,
    kind: 'pattern',
    at: 1500,
    stream: 'stdout',
    pattern: text,
    excerpt: `${text} http://127.0.0.1:3000`,
    record,
  };
}

// ------------------------------------------------------------------ tests

test('an unverified cancellation returns a stoppable ID rather than dropping ownership', async t => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({ reason: 'startup' }, ctx);
  env.manager.startError = Object.assign(new Error('job-1 may still be running'), {code:'cleanup_unverified'});
  const start = await env.host.start({command:'sleep 6'}, callInfo(ctx));
  assert.equal(start.ok, false);
  assert.equal(start.job?.id, 'job-1');
  const stop = await env.host.stop({id:start.job!.id}, callInfo(ctx));
  assert.equal(stop.ok, true);
  assert.deepEqual(env.manager.stops, ['job-1']);
});

test('start creates a private job dir, maps events with ownership and logs paths', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({ reason: 'startup' }, ctx);
  const tools = createProcessToolDefinitions(env.host);
  const startTool = tools.find((tool) => tool.name === 'process_start');
  assert.ok(startTool);

  const result = await startTool.execute(
    'call-1',
    {
      command: 'npm run dev',
      cwd: 'sub',
      label: '  dev   server ',
      patterns: ['READY', 'READY', 'ERROR'],
      wake_on: ['pattern', 'exit'],
      deadline_ms: 60_000,
    },
    undefined,
    undefined,
    ctx,
  );
  assert.equal(result.isError, false);
  const structured = result.structuredContent as unknown as {
    ok: boolean;
    operation: string;
    job: Record<string, unknown>;
  };
  assert.equal(structured.ok, true);
  assert.equal(structured.operation, 'start');
  assert.deepEqual(result.details, structured);
  const text = (result.content[0] as { text: string }).text;
  assert.match(text, /job job-1/);
  assert.match(text, /state=running/);
  assert.match(text, /stdout: \/.*\/process-jobs\/session-1\/rt-1\/job-1\/stdout\.log/);
  assert.match(text, /stderr: \/.*\/process-jobs\/session-1\/rt-1\/job-1\/stderr\.log/);
  assert.match(text, /deadline=1970-01-01T00:01:01\.000Z/);

  const job = structured.job;
  assert.equal(job.id, 'job-1');
  assert.equal(job.cwd, '/work/sub');
  assert.equal(job.label, 'dev server');
  assert.equal(job.controlAvailable, true);
  assert.equal(job.historical, false);
  assert.equal(job.deadlineAt, 61_000);

  assert.equal(env.manager.options?.sessionId, 'session-1');
  assert.equal(env.manager.options?.runtimeId, 'rt-1');
  const started = env.manager.starts[0];
  assert.equal(started.request.timeoutMs, 60_000);
  assert.deepEqual(started.request.patterns, ['READY', 'ERROR']);
  assert.equal(started.request.jobDir, path.join(env.stateRoot, 'process-jobs', 'session-1', 'rt-1', 'job-1'));
  const jobStat = await stat(started.request.jobDir);
  assert.equal(jobStat.mode & 0o777, 0o700);

  started.hooks.onEvent(patternEvent(makeRecord(env.manager.options!, started.request)));
  await eventually(() => env.deliveries[0]?.log.records.length === 1, 'pattern event record');
  const [event] = env.deliveries[0].log.records;
  assert.equal(event.kind, 'pattern');
  assert.equal(event.notify, 'turn');
  assert.equal(event.owner.sessionId, 'session-1');
  assert.equal(event.owner.runtimeId, 'rt-1');
  assert.equal(event.owner.anchorEntryId, 'entry-a1');
  assert.equal(event.owner.rootToolCallId, 'call-1');
  assert.ok(path.isAbsolute(event.stdoutPath));
  assert.ok(path.isAbsolute(event.stderrPath));
  assert.equal(event.pattern, 'READY');
  assert.equal(event.text, '', 'do not expose the surrounding matched line');
  assert.equal(event.stream, 'stdout');
  assert.equal(event.coalesceKey, undefined, 'one-shot patterns are not repeat-coalesced');
  // Busy host: nothing was dispatched while the tool call was running.
  assert.deepEqual(env.deliveries[0].log.safeIdle, []);
  assert.deepEqual(env.sent, []);
});

test('terminal events carry status/exit/signal/reason and capture health', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'false' }, callInfo(ctx));
  const started = env.manager.starts[0];
  const record: JobRecord = {
    ...makeRecord(env.manager.options!, started.request),
    state: 'failed',
    exitCode: 7,
    cause: 'natural',
    endedAt: 2000,
  };
  started.hooks.onEvent({
    id: 'ev-terminal-1',
    jobId: 'job-1',
    kind: 'terminal',
    at: 2000,
    record,
  });
  await eventually(() => env.deliveries[0]?.log.records.length === 1, 'terminal record');
  const [event] = env.deliveries[0].log.records;
  assert.deepEqual(event.terminal, {
    status: 'failed',
    exitCode: 7,
    signal: null,
    reason: 'natural',
  });
  assert.match(event.text, /cleanup=not_needed/);
  assert.match(event.text, /capture=complete/);
  assert.throws(
    () =>
      toProcessEvent(
        {
          id: 'ev-bad',
          jobId: 'job-1',
          kind: 'pattern',
          at: 1,
          record: { ...record, logs: { stdout: 'relative.log', stderr: 'relative.log' } },
        },
        event.owner,
        'turn',
      ),
    /absolute/,
  );
});

test('nested codemode tool calls anchor to the outer assistant entry', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  const result = await env.host.start({ command: 'sleep 1' }, callInfo(ctx, 'call-1/3'));
  assert.equal(result.ok, true);
  assert.equal(result.job?.id, 'job-1');
  const started = env.manager.starts[0];
  started.hooks.onEvent(patternEvent(makeRecord(env.manager.options!, started.request)));
  await eventually(() => env.deliveries[0]?.log.records.length === 1, 'nested event record');
  const [event] = env.deliveries[0].log.records;
  // Ownership is resolved from the branch, not from the nested call id.
  assert.equal(event.owner.anchorEntryId, 'entry-a1');
  assert.equal(event.owner.rootToolCallId, 'call-1');
});

test('invalid input, unresolved anchor and cancellation launch nothing', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);

  const tooMany = await env.host.start(
    { command: 'x', patterns: ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i'] },
    callInfo(ctx),
  );
  assert.equal(tooMany.ok, false);
  assert.equal(tooMany.error?.code, 'validation');

  const emptyPattern = await env.host.start({ command: 'x', patterns: [''] }, callInfo(ctx));
  assert.equal(emptyPattern.error?.code, 'validation');

  const cooldownWithoutRepeat = await env.host.start(
    { command: 'x', cooldown_ms: 5000 },
    callInfo(ctx),
  );
  assert.equal(cooldownWithoutRepeat.error?.code, 'validation');

  const unknownProperty = await env.host.start(
    { command: 'x', unexpected: true } as unknown as { command: string },
    callInfo(ctx),
  );
  assert.equal(unknownProperty.error?.code, 'validation');

  const { ctx: foreignBranch } = makeCtx({ toolCallIds: ['other-call'] });
  const unresolved = await env.host.start({ command: 'x' }, callInfo(foreignBranch));
  assert.equal(unresolved.error?.code, 'owner_unresolved');

  const controller = new AbortController();
  controller.abort();
  const cancelled = await env.host.start(
    { command: 'x' },
    { toolCallId: 'call-1', signal: controller.signal, ctx },
  );
  assert.equal(cancelled.error?.code, 'cancelled');

  assert.equal(env.manager.starts.length, 0, 'no spawn for invalid, unowned or cancelled input');
});

test('runtime start failures keep their operation code and no job evidence', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  env.manager.startError = Object.assign(new Error('8 jobs already running'), {
    code: 'capacity',
  });
  const result = await env.host.start({ command: 'sleep 1' }, callInfo(ctx));
  assert.equal(result.ok, false);
  assert.equal(result.error?.code, 'capacity');
  assert.match(result.error?.message ?? '', /8 jobs/);
  assert.equal(result.job, undefined);
});

test('inspect lists compact records and returns a bounded preview with pending count', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'one' }, callInfo(ctx, 'call-1'));
  await env.host.start({ command: 'two' }, callInfo(ctx, 'call-2'));
  const deliveryCount = env.deliveries.length;

  const list = await env.host.inspect({}, callInfo(ctx));
  assert.equal(list.ok, true);
  assert.equal(list.jobs?.length, 2);
  const listText = list.jobs!.map((job) => `${job.id} ${job.stdoutPath}`).join('\n');
  assert.match(listText, /job-1/);
  assert.match(listText, /job-2/);
  assert.equal(env.deliveries.length, deliveryCount, 'listing must not create delivery state');

  const started = env.manager.starts[0];
  started.hooks.onEvent(patternEvent(makeRecord(env.manager.options!, started.request)));
  await eventually(() => env.deliveries[0]?.log.records.length === 1, 'pattern record');

  const single = await env.host.inspect({ id: 'job-1', tail_lines: 5 }, callInfo(ctx));
  assert.equal(single.ok, true);
  assert.equal(single.job?.id, 'job-1');
  assert.equal(single.notifications?.recorded, 1);
  assert.equal(single.notifications?.pending, 1);
  assert.equal(single.job?.pendingEvents, 1);
  assert.match(single.preview?.stdout ?? '', /READY/);
  assert.equal(single.preview?.truncated, false);

  const badTail = await env.host.inspect({ id: 'job-1', tail_lines: 201 }, callInfo(ctx));
  assert.equal(badTail.error?.code, 'validation');

  const missing = await env.host.inspect({ id: 'job-nope' }, callInfo(ctx));
  assert.equal(missing.error?.code, 'not_found');
});

test('same-session historical metadata is read-only; foreign ids are never scanned', async (t) => {
  const env = await makeEnv(t);
  const jobDir = path.join(env.stateRoot, 'process-jobs', 'session-1', 'rt-old', 'job-old');
  await mkdir(jobDir, { recursive: true, mode: 0o700 });
  await writeFile(path.join(jobDir, 'stdout.log'), 'old output line\nsecond line\n');
  await writeFile(
    path.join(jobDir, 'meta.json'),
    JSON.stringify({
      id: 'job-old',
      sessionId: 'session-1',
      runtimeId: 'rt-old',
      command: 'old server',
      cwd: '/work',
      label: 'old',
      acceptedAt: 1,
      startedAt: 2,
      endedAt: null,
      state: 'running',
      exitCode: null,
      signal: null,
      cause: null,
      pid: 999,
      pgid: 999,
      logs: {
        stdout: path.join(jobDir, 'stdout.log'),
        stderr: path.join(jobDir, 'stderr.log'),
      },
      capture: {
        transport: 'pipe',
        status: 'incomplete',
        bytes: { stdout: 30, stderr: 0 },
        discarded: { stdout: 0, stderr: 0 },
        diagnostics: [{ stream: 'stdout', code: 'write_failed', atOffset: 10, at: 3 }],
      },
      cleanup: { status: 'unknown' },
      crashCleanup: 'unavailable',
      control: { available: false },
      pendingEvents: 0,
    }),
  );

  const foreignDir = path.join(
    env.stateRoot,
    'process-jobs',
    'other-session',
    'rt-foreign',
    'job-foreign',
  );
  await mkdir(foreignDir, { recursive: true, mode: 0o700 });
  await writeFile(path.join(foreignDir, 'metadata.json'), JSON.stringify({ id: 'job-foreign' }));

  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);

  const historical = await env.host.inspect(
    { id: 'job-old', tail_lines: 5, stream: 'stdout' },
    callInfo(ctx),
  );
  assert.equal(historical.ok, true);
  assert.equal(historical.job?.historical, true);
  assert.equal(historical.job?.state, 'unknown', 'persisted live state cannot be trusted');
  assert.equal(historical.job?.controlAvailable, false);
  assert.match(historical.job?.controlReason ?? '', /historical/);
  assert.equal(historical.job?.captureStatus, 'incomplete');
  assert.equal(historical.job?.jobDir, jobDir);
  assert.match(historical.preview?.stdout ?? '', /old output line/);

  const foreign = await env.host.inspect({ id: 'job-foreign' }, callInfo(ctx));
  assert.equal(foreign.ok, false);
  assert.equal(foreign.error?.code, 'not_found');

  const traversal = await env.host.inspect({ id: '../escape' }, callInfo(ctx));
  assert.equal(traversal.error?.code, 'validation');

  assert.equal(env.deliveries.length, 0, 'historical inspection creates no delivery state');
});

test('stop retires pending events first, retires its own terminal event, and reports cleanup', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'server', patterns: ['READY'] }, callInfo(ctx));
  const started = env.manager.starts[0];
  started.hooks.onEvent(patternEvent(makeRecord(env.manager.options!, started.request)));
  await eventually(() => env.deliveries[0]?.log.records.length === 1, 'pattern record');
  env.order.length = 0;

  const result = await env.host.stop({ id: 'job-1' }, callInfo(ctx));
  assert.equal(result.ok, true);
  assert.equal(result.job?.state, 'stopped');
  assert.equal(result.job?.cause, 'stop');
  assert.deepEqual(env.order, ['retire:job-1', 'stop:job-1', 'retire:job-1']);
  assert.equal(result.notifications?.retired, 2, 'pattern and terminal events stay retired');
  assert.equal(result.notifications?.pending, 0);
  const text = result.job ? 'job ' + result.job.id : '';
  assert.match(text, /job-1/);

  const repeat = await env.host.stop({ id: 'job-1' }, callInfo(ctx));
  assert.equal(repeat.ok, true, 'idempotent for a terminal job');

  const unknown = await env.host.stop({ id: 'job-nope' }, callInfo(ctx));
  assert.equal(unknown.ok, false);
  assert.equal(unknown.error?.code, 'not_owned');
});

test('stop refuses historical jobs and reports incomplete cleanup honestly', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  const historical = await env.host.stop({ id: 'job-old' }, callInfo(ctx));
  assert.equal(historical.error?.code, 'not_owned');

  env.manager.cleanup = 'incomplete';
  await env.host.start({ command: 'server' }, callInfo(ctx));
  const stopped = await env.host.stop({ id: 'job-1' }, callInfo(ctx));
  assert.equal(stopped.ok, false);
  assert.equal(stopped.error?.code, 'cleanup_incomplete');
  assert.equal(stopped.job?.cleanupStatus, 'incomplete');
  assert.match(stopped.job?.stdoutPath ?? '', /stdout\.log$/);

  env.manager.stopError = new Error('signal permission denied');
  const failed = await env.host.stop({ id: 'job-1' }, callInfo(ctx));
  assert.equal(failed.ok, false);
  assert.equal(failed.error?.code, 'internal');
  assert.equal(failed.job?.id, 'job-1', 'known job evidence survives a failed stop');
});

test('settle outcomes and input provenance; compaction uses the same delivery fences', async (t) => {
  const env = await makeEnv(t);
  const { ctx, state } = makeCtx();
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'server' }, callInfo(ctx));
  const delivery = env.deliveries[0].log;

  await env.host.beforeAgentStart(
    { messageType: 'custom', message: { customType: 'other-extension' } },
    ctx,
  );
  await env.host.agentSettled({ aborted: false }, ctx);
  assert.deepEqual(delivery.settled.at(-1), {
    aborted: false,
    notificationInitiatedRun: false,
  });
  assert.equal(delivery.safeIdle.at(-1), 'external-settle');

  await env.host.beforeAgentStart(
    { messageType: 'custom', message: { customType: NOTIFICATION_CUSTOM_TYPE } },
    ctx,
  );
  await env.host.agentSettled({ aborted: false }, ctx);
  assert.deepEqual(delivery.settled.at(-1), {
    aborted: false,
    notificationInitiatedRun: false, // unauthenticated custom type cannot establish causality
  });

  await env.host.agentSettled({ aborted: true }, ctx);
  assert.deepEqual(delivery.settled.at(-1), {
    aborted: true,
    notificationInitiatedRun: false,
    outcome: 'aborted',
  });

  // Extension and unaccepted input do not release the hold.
  env.host.input({ source: 'extension' }, ctx);
  env.host.input({ source: 'interactive' }, ctx);
  assert.deepEqual(delivery.humanInput, []);
  // The accepted run boundary releases it.
  env.host.beforeAgentStart({ messageType: 'user', prompt: 'continue' }, ctx);
  assert.deepEqual(delivery.humanInput, ['interactive']);

  // Handled input never starts a run, so a later extension settle cannot wake.
  env.host.input({ source: 'interactive' }, ctx);
  await env.host.agentSettled({ aborted: false }, ctx);
  assert.deepEqual(delivery.humanInput, ['interactive']);

  await env.host.sessionTree({}, ctx);
  assert.equal(delivery.branchChanged, 1);

  // Compaction probe is demand-driven and bounded.
  state.idle = true;
  await env.host.beforeAgentStart({ messageType: 'user', prompt: 'continue' }, ctx);
  await env.host.agentSettled({ aborted: false }, ctx);
  delivery.safeIdle.length = 0;
  await env.host.sessionCompact({}, ctx);
  assert.equal(env.timers.length, 1);
  env.timers.pop()!();
  assert.deepEqual(delivery.safeIdle, ['operation-finished']);

  // Compaction rechecks with the delivery module rather than bypassing holds.
  delivery.safeIdle.length = 0;
  await env.host.sessionCompact({}, ctx);
  env.timers.pop()!();
  assert.deepEqual(delivery.safeIdle, ['operation-finished']);
});

test('RPC input releases the hold only under explicit host policy', async (t) => {
  const untrusted = await makeEnv(t);
  const first = makeCtx();
  untrusted.host.sessionStart({}, first.ctx);
  await untrusted.host.start({ command: 'server' }, callInfo(first.ctx));
  untrusted.host.input({ source: 'rpc' }, first.ctx);
  untrusted.host.beforeAgentStart({ messageType: 'user', prompt: 'continue' }, first.ctx);
  assert.deepEqual(untrusted.deliveries[0].log.humanInput, []);

  const trusted = await makeEnv(t, { trustRpc: true });
  const second = makeCtx();
  trusted.host.sessionStart({}, second.ctx);
  await trusted.host.start({ command: 'server' }, callInfo(second.ctx));
  trusted.host.input({ source: 'rpc' }, second.ctx);
  trusted.host.beforeAgentStart({ messageType: 'user', prompt: 'continue' }, second.ctx);
  assert.deepEqual(trusted.deliveries[0].log.humanInput, ['trusted-rpc']);
});

test('an idle event may dispatch once; a busy event never does', async (t) => {
  const env = await makeEnv(t);
  const { ctx, state } = makeCtx({ idle: true });
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'server', patterns: ['READY'] }, callInfo(ctx));
  const started = env.manager.starts[0];
  started.hooks.onEvent(patternEvent(makeRecord(env.manager.options!, started.request)));
  await eventually(() => env.timers.length === 1, 'idle coalescing timer');
  env.timers.pop()!();
  await eventually(() => env.deliveries[0].log.safeIdle.length === 1, 'idle dispatch');
  assert.deepEqual(env.deliveries[0].log.safeIdle, ['external-event']);

  state.idle = false;
  started.hooks.onEvent(patternEvent(makeRecord(env.manager.options!, started.request)));
  await eventually(() => env.deliveries[0].log.records.length === 2, 'second record');
  assert.deepEqual(env.deliveries[0].log.safeIdle, ['external-event']);
});

test('delivery record failures stay visible without discarding the job', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'server' }, callInfo(ctx));
  env.deliveries[0].log.failRecord = Object.assign(new Error('outbox is full'), {
    code: 'budget',
  });
  const started = env.manager.starts[0];
  started.hooks.onEvent(patternEvent(makeRecord(env.manager.options!, started.request)));
  await eventually(() => env.errors.length >= 1, 'adapter warning');
  const inspected = await env.host.inspect({ id: 'job-1' }, callInfo(ctx));
  assert.equal(inspected.ok, true);
  assert.ok(
    inspected.warnings?.some((warning) => /outbox is full/.test(warning)),
    JSON.stringify(inspected.warnings),
  );
  assert.match(inspected.job?.stdoutPath ?? '', /stdout\.log$/);
});

test('shutdown fences the runtime, retains logs and never restores control', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'server' }, callInfo(ctx));
  env.order.length = 0;
  await env.host.sessionShutdown({ reason: 'reload' }, ctx);
  assert.deepEqual(env.order.sort(), ['dispose', 'shutdown']);
  assert.equal(env.deliveries[0].log.dispose, 1);
  assert.equal(env.manager.shutdown, 1);

  const old = await env.host.stop({ id: 'job-1' }, callInfo(ctx));
  assert.equal(old.error?.code, 'not_owned');
  assert.equal(env.deliveries.length, 1, 'refusal creates no new delivery state');

  const restarted = await env.host.start({ command: 'server again' }, callInfo(ctx));
  assert.equal(restarted.ok, true);
  assert.equal(env.manager.options?.runtimeId, 'rt-2', 'a new generation is used');
  assert.equal(env.deliveries.length, 2);
  assert.deepEqual(env.deliveries[1].log.records, [], 'old pending events are never replayed');

  await env.host.dispose();
  const afterDispose = await env.host.start({ command: 'server' }, callInfo(ctx));
  assert.equal(afterDispose.error?.code, 'disposed');
});

test('unexpected session replacement fences the previous runtime', async (t) => {
  const env = await makeEnv(t);
  const first = makeCtx();
  env.host.sessionStart({}, first.ctx);
  await env.host.start({ command: 'server' }, callInfo(first.ctx));

  const second = makeCtx({ sessionId: 'session-2' });
  const result = await env.host.start({ command: 'other' }, callInfo(second.ctx));
  assert.equal(result.ok, true);
  assert.equal(env.deliveries.length, 2);
  await eventually(() => env.deliveries[0].log.dispose === 1, 'old delivery disposal');
  assert.ok(
    env.errors.some((error) => (error as { code?: string }).code === 'scope'),
    'the unexpected replacement is reported, not silently reused',
  );
});


test('branch divergence retires a job irreversibly even with no pending events', async (t) => {
  const env = await makeEnv(t);
  const { ctx, branch } = makeCtx();
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'server' }, callInfo(ctx));
  const started = env.manager.starts[0];
  const record = makeRecord(env.manager.options!, started.request);

  // Leave the launch ancestry: the anchor entry is no longer on the branch.
  branch.splice(0, branch.length, assistantEntry('entry-b1', ['call-9']));
  await env.host.sessionTree({}, ctx);
  assert.equal(env.deliveries[0].log.branchChanged, 1);

  // Return to the launch branch; retirement stays irreversible.
  branch.splice(0, branch.length, assistantEntry('entry-a1', ['call-1', 'call-2']));
  await env.host.sessionTree({}, ctx);

  started.hooks.onEvent(patternEvent(record));
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(env.deliveries[0].log.records, [], 'retired job events are never recorded');
  assert.deepEqual(env.deliveries[0].log.safeIdle, []);

  // Control is not retired: the diverged job can still be inspected and stopped.
  const inspected = await env.host.inspect({ id: 'job-1' }, callInfo(ctx));
  assert.equal(inspected.ok, true);
  assert.equal(inspected.job?.historical, false);
  const stopped = await env.host.stop({ id: 'job-1' }, callInfo(ctx));
  assert.equal(stopped.ok, true);

  // A job launched on the current branch still works.
  const second = await env.host.start({ command: 'other' }, callInfo(ctx, 'call-2'));
  assert.equal(second.ok, true);
  const secondStart = env.manager.starts[1];
  secondStart.hooks.onEvent(patternEvent(makeRecord(env.manager.options!, secondStart.request)));
  await eventually(() => env.deliveries[0].log.records.length === 1, 'live job record');
});

test('extension-originated runs invalidate stale human input provenance', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  await env.host.start({ command: 'server' }, callInfo(ctx));
  const delivery = env.deliveries[0].log;

  env.host.input({ source: 'interactive' }, ctx);
  env.host.input({ source: 'extension' }, ctx);
  env.host.beforeAgentStart({ messageType: 'user', prompt: 'extension wake' }, ctx);
  assert.deepEqual(delivery.humanInput, [], 'stale human provenance must not release the hold');

  // Untrusted RPC input also invalidates a consumed interactive input.
  env.host.input({ source: 'interactive' }, ctx);
  env.host.input({ source: 'rpc' }, ctx);
  env.host.beforeAgentStart({ messageType: 'user', prompt: 'rpc wake' }, ctx);
  assert.deepEqual(delivery.humanInput, [], 'untrusted RPC input must not inherit human provenance');

  // A fresh human input followed by its own accepted run does release it.
  env.host.input({ source: 'interactive' }, ctx);
  env.host.beforeAgentStart({ messageType: 'user', prompt: 'human prompt' }, ctx);
  assert.deepEqual(delivery.humanInput, ['interactive']);

  // A custom message from another extension cannot release pending provenance.
  env.host.input({ source: 'interactive' }, ctx);
  env.host.beforeAgentStart(
    { messageType: 'custom', message: { customType: 'other-extension' } },
    ctx,
  );
  env.host.beforeAgentStart({ messageType: 'user', prompt: 'later run' }, ctx);
  assert.deepEqual(delivery.humanInput, ['interactive']);
});


test('preview bytes stay within one global 16 KiB budget across both streams', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  env.manager.tail = { stdout: 'a'.repeat(20_000), stderr: 'b'.repeat(20_000) };
  await env.host.start({ command: 'server' }, callInfo(ctx));
  const result = await env.host.inspect({ id: 'job-1', tail_lines: 200 }, callInfo(ctx));
  assert.equal(result.ok, true);
  const combined =
    Buffer.byteLength(result.preview?.stdout ?? '', 'utf8') +
    Buffer.byteLength(result.preview?.stderr ?? '', 'utf8');
  assert.ok(combined <= 16 * 1024, `combined preview is ${combined} bytes`);
  assert.equal(result.preview?.truncated, true);
});

test('command display is bounded while the full request keeps the command', async (t) => {
  const env = await makeEnv(t);
  const { ctx } = makeCtx();
  env.host.sessionStart({}, ctx);
  const command = 'echo ' + 'x'.repeat(1200);
  const result = await env.host.start({ command }, callInfo(ctx));
  assert.equal(result.ok, true);
  assert.ok((result.job?.command.length ?? 0) < 560);
  assert.match(result.job?.command ?? '', /\[command truncated\]/);
  assert.equal(env.manager.starts[0].request.command, command);
});

for (const first of ['timer', 'terminal', 'abort'] as const) {
  test(`wait boundary snapshots ${first} before later callbacks`, async (t) => {
    const env = await makeEnv(t);
    const { ctx } = makeCtx();
    const abort = new AbortController();
    const result = env.host.start({ command: 'server', wait_ms: 50, wake_on: [], tail_lines: 0 }, { ...callInfo(ctx), signal: abort.signal });
    await eventually(() => env.timers.length === 1, 'accepted start wait timer');
    const timer = env.timers[0];
    const { hooks, request } = env.manager.starts[0];
    const terminal: JobRecord = { ...makeRecord(env.manager.options!, request), state: 'succeeded', exitCode: 0, cause: 'natural', endedAt: 1050 };
    if (first === 'timer') timer();
    if (first === 'abort') abort.abort();
    assert(!env.order.some((item) => item.startsWith('stop:')), 'never stops accepted jobs');
    hooks.onEvent({ id: `${request.id}:evt:1`, jobId: request.id, at: 1050, kind: 'terminal', record: terminal });
    if (first === 'terminal') timer();
    const observed = await result;
    assert.equal(observed.wait?.outcome, first === 'timer' ? 'timeout' : first === 'abort' ? 'aborted' : 'terminal');
    assert.equal(observed.job?.state, first === 'terminal' ? 'succeeded' : 'running');
    assert.deepEqual(observed.observedEventIds, first === 'terminal' ? [`${request.id}:evt:1`] : undefined);
    const next = await env.host.wait({ ids: [request.id], wait_ms: 1 }, callInfo(ctx));
    assert.equal(next.wait?.outcome, 'terminal', 'a later event is independently observable');
  });
}
