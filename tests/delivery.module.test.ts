import test from 'node:test';
import assert from 'node:assert/strict';
import { createDeliveryModule, DeliveryError, type DeliveryModuleOptions } from '../src/delivery.ts';
import type {
  DeliveryBatch,
  DeliveryPort,
  Evidence,
  HostSnapshot,
  OutboxStore,
  ProcessEvent,
  TranscriptReceipt,
} from '../src/delivery-contract.ts';

const ANCHOR = 'entry-anchor';

interface MemoryRecord {
  event: ProcessEvent;
  evidence: Evidence;
}

class MemoryStore implements OutboxStore {
  readonly records = new Map<string, MemoryRecord>();
  gate: Promise<void> | undefined;
  failNextList = 0;

  async append(event: ProcessEvent): Promise<void> {
    if (this.records.has(event.id)) return;
    this.records.set(event.id, {
      event: structuredClone(event),
      evidence: { eventId: event.id, recordedAt: Date.now(), attempts: [] },
    });
  }

  async list(): Promise<readonly { event: ProcessEvent; evidence: Evidence }[]> {
    if (this.failNextList > 0) {
      this.failNextList -= 1;
      throw new Error('simulated outbox read failure');
    }
    if (this.gate) await this.gate;
    return [...this.records.values()]
      .sort((a, b) => a.event.id.localeCompare(b.event.id))
      .map((record) => structuredClone(record));
  }

  async updateEvidence(eventId: string, evidence: Evidence): Promise<void> {
    const record = this.records.get(eventId);
    if (!record) throw new Error(`missing event ${eventId}`);
    record.evidence = structuredClone(evidence);
  }
}

interface FakeState {
  sessionId: string;
  runtimeId: string;
  idle: boolean;
  pendingMessages: boolean;
  branchEntryIds: Set<string>;
  receipts: TranscriptReceipt[];
  sent: DeliveryBatch[];
  sendErrors: unknown[];
}

class FakePort implements DeliveryPort {
  readonly state: FakeState;

  constructor(state: FakeState) {
    this.state = state;
  }

  snapshot(): HostSnapshot {
    return {
      sessionId: this.state.sessionId,
      runtimeId: this.state.runtimeId,
      idle: this.state.idle,
      pendingMessages: this.state.pendingMessages,
      branchEntryIds: new Set(this.state.branchEntryIds),
      receipts: this.state.receipts.map((receipt) => ({
        ...receipt,
        eventIds: [...receipt.eventIds],
      })),
    };
  }

  send(batch: DeliveryBatch): void {
    const error = this.state.sendErrors.shift();
    if (error !== undefined) throw error;
    this.state.sent.push(structuredClone(batch));
  }
}

function makeState(): FakeState {
  return {
    sessionId: 'sess-1',
    runtimeId: 'rt-1',
    idle: true,
    pendingMessages: false,
    branchEntryIds: new Set([ANCHOR]),
    receipts: [],
    sent: [],
    sendErrors: [],
  };
}

interface FakeClock {
  now: () => number;
  setTimer: (callback: () => void, delayMs: number) => unknown;
  clearTimer: (handle: unknown) => void;
  advance: (ms: number) => void;
  readonly pendingTimers: number;
}

function fakeClock(start = 1_000_000): FakeClock {
  let time = start;
  let nextId = 1;
  const timers = new Map<number, { at: number; callback: () => void }>();
  return {
    now: () => time,
    setTimer: (callback, delayMs) => {
      const id = nextId++;
      timers.set(id, { at: time + delayMs, callback });
      return id;
    },
    clearTimer: (handle) => {
      timers.delete(handle as number);
    },
    advance: (ms) => {
      time += ms;
      for (const [id, timer] of [...timers]) {
        if (timer.at <= time) {
          timers.delete(id);
          timer.callback();
        }
      }
    },
    get pendingTimers() {
      return timers.size;
    },
  };
}

interface Harness {
  module: ReturnType<typeof createDeliveryModule>;
  store: MemoryStore;
  state: FakeState;
  port: FakePort;
  clock: FakeClock;
  errors: unknown[];
}

function makeHarness(overrides: Partial<DeliveryModuleOptions> = {}): Harness {
  const clock = fakeClock();
  const store = new MemoryStore();
  const state = makeState();
  const port = new FakePort(state);
  const errors: unknown[] = [];
  const module = createDeliveryModule({
    port,
    store,
    sessionId: 'sess-1',
    runtimeId: 'rt-1',
    now: clock.now,
    setTimer: clock.setTimer,
    clearTimer: clock.clearTimer,
    createBatchId: (sequence) => `batch-${sequence}`,
    onError: (error) => errors.push(error),
    ...overrides,
  });
  return { module, store, state, port, clock, errors };
}

function makeEvent(overrides: Partial<ProcessEvent> & { id: string }): ProcessEvent {
  const base: ProcessEvent = {
    schema: 1,
    id: overrides.id,
    jobId: 'job-1',
    owner: {
      sessionId: 'sess-1',
      runtimeId: 'rt-1',
      anchorEntryId: ANCHOR,
      rootToolCallId: 'tool-1',
    },
    createdAt: 1000,
    kind: 'pattern',
    notify: 'turn',
    stdoutPath: '/tmp/pi-delivery-stdout.log',
    stderrPath: '/tmp/pi-delivery-stderr.log',
    text: 'matched output',
  };
  return {
    ...base,
    ...overrides,
    owner: { ...base.owner, ...(overrides.owner ?? {}) },
  };
}

async function flush(): Promise<void> {
  for (let index = 0; index < 8; index += 1) {
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
}

function externalBoundary(h: Harness): void {
  h.module.humanInput('interactive');
  h.module.settled({ aborted: false, notificationInitiatedRun: false });
}

function acceptBatch(h: Harness, batch: DeliveryBatch, eventIds: readonly string[] = batch.eventIds): void {
  const entryId = `entry-${batch.id}`;
  h.state.branchEntryIds.add(entryId);
  h.state.receipts.push({ entryId, batchId: batch.id, eventIds });
}

function isDeliveryError(code: string) {
  return (error: unknown): boolean => error instanceof DeliveryError && error.code === code;
}

test('record persists first; safeIdle sends one idle turn batch with ids, status and paths', async () => {
  const h = makeHarness();
  await h.module.record(
    makeEvent({
      id: 'evt-1',
      kind: 'terminal',
      terminal: { status: 'failed', exitCode: 7, signal: null, reason: 'exit 7' },
    }),
  );
  assert.equal(h.state.sent.length, 0);
  const before = await h.store.list();
  assert.equal(before.length, 1);
  assert.equal(before[0].evidence.attempts.length, 0);

  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  const batch = h.state.sent[0];
  assert.equal(batch.triggerTurn, true);
  assert.deepEqual(batch.eventIds, ['evt-1']);
  assert.equal(batch.id, 'batch-0');
  assert.ok(batch.content.includes('event=evt-1'));
  assert.ok(batch.content.includes('job=job-1'));
  assert.ok(batch.content.includes('status=failed'));
  assert.ok(batch.content.includes('exit=7'));
  assert.ok(batch.content.includes('signal=none'));
  assert.ok(batch.content.includes('reason="exit 7"'));
  assert.ok(batch.content.includes('stdout=/tmp/pi-delivery-stdout.log'));
  assert.ok(batch.content.includes('stderr=/tmp/pi-delivery-stderr.log'));

  const after = await h.store.list();
  assert.equal(after.length, 1, 'transport never deletes the durable row');
  assert.equal(after[0].evidence.attempts.length, 1);
  assert.equal(after[0].evidence.attempts[0].batchId, 'batch-0');
  assert.equal(after[0].evidence.attempts[0].wake, true);
  assert.equal(after[0].evidence.accepted, undefined);
});

test('record is idempotent per event id and renders upstream coalesce counters', async () => {
  const h = makeHarness();
  const event = makeEvent({ id: 'evt-1', suppressedCount: 7 });
  await h.module.record(event);
  await h.module.record(event);
  assert.equal((await h.store.list()).length, 1);
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  assert.ok(h.state.sent[0].content.includes('coalesced=7'));
});

test('busy host is never steered; a later external boundary delivers', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-1' }));

  h.state.idle = false;
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 0);

  h.state.idle = true;
  h.state.pendingMessages = true;
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 0);

  h.state.pendingMessages = false;
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
});

test('aborted settle holds delivery until genuine interactive or trusted RPC input', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-1' }));
  h.module.settled({ aborted: true, notificationInitiatedRun: false });

  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 0);

  h.module.humanInput('trusted-rpc'); // trustRpc defaults to false
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 0);

  h.module.humanInput('interactive');
  h.module.settled({ aborted: false, notificationInitiatedRun: false });
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 1);
});

test('trusted RPC may release the hold only when host policy opts in', async () => {
  const h = makeHarness({ trustRpc: true });
  await h.module.record(makeEvent({ id: 'evt-1' }));
  h.module.settled({ aborted: true, notificationInitiatedRun: false });
  h.module.humanInput('trusted-rpc');
  h.module.settled({ aborted: false, notificationInitiatedRun: false });
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 1);
});

test('owner anchors must stay on the active ancestry; divergence retires irreversibly', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-1' }));

  h.state.branchEntryIds = new Set(['other-entry']);
  await h.module.branchChanged();
  let evidence = await h.module.inspect();
  assert.equal(evidence[0].retired, 'branch-diverged');

  // Returning to the launch anchor must not revive retirement.
  h.state.branchEntryIds = new Set([ANCHOR, 'entry-child']);
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 0);

  await h.module.record(makeEvent({ id: 'evt-2' }));
  evidence = await h.module.inspect();
  assert.equal(evidence.find((entry) => entry.eventId === 'evt-2')?.retired, 'branch-diverged');

  // Per-anchor retirement, not a global kill switch: a valid new launch works.
  h.state.branchEntryIds.add('entry-other');
  await h.module.record(
    makeEvent({
      id: 'evt-3',
      owner: {
        sessionId: 'sess-1',
        runtimeId: 'rt-1',
        anchorEntryId: 'entry-other',
        rootToolCallId: 'tool-3',
      },
    }),
  );
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  assert.deepEqual(h.state.sent[0].eventIds, ['evt-3']);
});

test('context batches append without a wake; receipts reconcile and survive compaction', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-ctx', notify: 'context' }));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  assert.equal(h.state.sent[0].triggerTurn, false);
  assert.deepEqual(h.state.sent[0].eventIds, ['evt-ctx']);

  h.state.branchEntryIds.add('entry-msg-1');
  h.state.receipts.push({
    entryId: 'entry-msg-1',
    batchId: h.state.sent[0].id,
    eventIds: ['evt-ctx'],
  });
  await h.module.safeIdle('external-event');
  let evidence = await h.module.inspect();
  assert.equal(evidence[0].accepted?.entryId, 'entry-msg-1');
  assert.equal(evidence[0].accepted?.batchId, 'batch-0');
  assert.equal(evidence[0].action, undefined, 'acceptance is not model action evidence');
  assert.equal(h.state.sent.length, 1);

  // A compacted model projection may no longer show the receipt; accepted rows
  // must not be retried to compensate.
  h.state.receipts = [];
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
});

test('a receipt from an unrecorded batch id is not acceptance', async () => {
  const h = makeHarness({ trustRpc: false });
  await h.module.record(makeEvent({ id: 'evt-1' }));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);

  h.state.branchEntryIds.add('entry-forged');
  h.state.receipts.push({
    entryId: 'entry-forged',
    batchId: 'batch-forged',
    eventIds: ['evt-1'],
  });
  await h.module.safeIdle('external-event');
  const evidence = await h.module.inspect();
  assert.equal(evidence[0].accepted, undefined);
});

test('off events are retained but never dispatched and do not consume the budget', async () => {
  const h = makeHarness();
  for (let index = 0; index < 64; index += 1) {
    await h.module.record(makeEvent({ id: `evt-off-${index}`, notify: 'off' }));
  }
  await h.module.record(makeEvent({ id: 'evt-live' }));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  assert.deepEqual(h.state.sent[0].eventIds, ['evt-live']);
  const evidence = await h.module.inspect();
  assert.equal(evidence.length, 65);
  assert.ok(evidence.filter((entry) => entry.eventId.startsWith('evt-off-')).every((entry) => entry.attempts.length === 0));
});

test('the 64-event budget rejects new events explicitly instead of dropping old rows', async () => {
  const h = makeHarness();
  for (let index = 0; index < 64; index += 1) {
    await h.module.record(makeEvent({ id: `evt-${index}` }));
  }
  await assert.rejects(
    () => h.module.record(makeEvent({ id: 'evt-over' })),
    isDeliveryError('budget'),
  );
  assert.equal((await h.module.inspect()).length, 64);
});

test('terminal events get priority and batches stay within 8 KiB with paths intact', async () => {
  const h = makeHarness();
  const longDirectory = `/tmp/${'a'.repeat(2400)}`;
  const stdoutPath = `${longDirectory}/stdout.log`;
  const stderrPath = `${longDirectory}/stderr.log`;
  await h.module.record(
    makeEvent({
      id: 'evt-pattern',
      createdAt: 1,
      stdoutPath,
      stderrPath,
      text: 'READY',
    }),
  );
  await h.module.record(
    makeEvent({
      id: 'evt-terminal',
      createdAt: 2,
      kind: 'terminal',
      terminal: { status: 'succeeded', exitCode: 0, signal: null, reason: 'exit 0' },
      stdoutPath,
      stderrPath,
      text: 'done',
    }),
  );

  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  const batch = h.state.sent[0];
  assert.ok(Buffer.byteLength(batch.content, 'utf8') <= 8192);
  const lines = batch.content.split('\n');
  assert.equal(lines.length, 1, 'the second event spills instead of cutting paths');
  assert.ok(lines[0].startsWith('event=evt-terminal'));
  assert.ok(lines[0].includes(stdoutPath));
  assert.ok(lines[0].includes(stderrPath));

  acceptBatch(h, batch);
  externalBoundary(h);
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 2);
  assert.deepEqual(h.state.sent[1].eventIds, ['evt-pattern']);
});

test('repeat wakes obey the cooldown through a bounded probe; terminal bypasses it', async () => {
  const h = makeHarness({ outputCooldownMs: 10_000 });
  await h.module.record(makeEvent({ id: 'evt-a', createdAt: 1, coalesceKey: 'stdout:READY' }));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  acceptBatch(h, h.state.sent[0]);

  await h.module.record(makeEvent({ id: 'evt-b', createdAt: 2, coalesceKey: 'stdout:READY' }));
  externalBoundary(h);
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 1);
  assert.equal(h.clock.pendingTimers, 1);

  h.clock.advance(9_999);
  await flush();
  assert.equal(h.state.sent.length, 1);
  assert.equal(h.clock.pendingTimers, 1);

  h.clock.advance(1);
  await flush();
  assert.equal(h.state.sent.length, 2);
  assert.deepEqual(h.state.sent[1].eventIds, ['evt-b']);
  assert.equal(h.clock.pendingTimers, 0);
  acceptBatch(h, h.state.sent[1]);

  h.clock.advance(120_000);
  await flush();
  assert.equal(h.state.sent.length, 2, 'no self-rearming wake chain');

  await h.module.record(
    makeEvent({
      id: 'evt-terminal',
      createdAt: 3,
      kind: 'terminal',
      terminal: { status: 'failed', exitCode: 1, signal: null, reason: 'exit 1' },
    }),
  );
  externalBoundary(h);
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 3);
  assert.deepEqual(h.state.sent[2].eventIds, ['evt-terminal']);
  assert.equal(h.clock.pendingTimers, 0);
});

test('a notification-initiated run without a verified outcome cannot drain spill', async () => {
  const h = makeHarness();
  await h.module.record(
    makeEvent({
      id: 'evt-a',
      createdAt: 1,
      kind: 'terminal',
      terminal: { status: 'succeeded', exitCode: 0, signal: null, reason: 'exit 0' },
    }),
  );
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  acceptBatch(h, h.state.sent[0]);

  await h.module.record(
    makeEvent({
      id: 'evt-b',
      createdAt: 2,
      kind: 'terminal',
      terminal: { status: 'succeeded', exitCode: 0, signal: null, reason: 'exit 0' },
    }),
  );
  h.module.settled({ aborted: false, notificationInitiatedRun: true });
  await h.module.safeIdle('external-settle');
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 1, 'own-run settle does not spend another permit');

  externalBoundary(h);
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 2);
  assert.deepEqual(h.state.sent[1].eventIds, ['evt-b']);
});

test('concurrent safeIdle calls send one batch', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-1' }));
  await Promise.all([h.module.safeIdle('external-event'), h.module.safeIdle('external-event')]);
  assert.equal(h.state.sent.length, 1);
});

test('send throw leaves the row and attempt, then retries the same ids at a later boundary', async () => {
  const h = makeHarness({ maxAttempts: 2 });
  h.state.sendErrors.push(new Error('offline transport'));
  await h.module.record(makeEvent({ id: 'evt-1' }));

  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 0);
  assert.equal(h.errors.length, 1);
  let evidence = await h.module.inspect();
  assert.equal(evidence[0].attempts.length, 1);
  assert.equal(evidence[0].accepted, undefined);

  externalBoundary(h);
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 1);
  assert.deepEqual(h.state.sent[0].eventIds, ['evt-1']);
  assert.equal(h.state.sent[0].id, 'batch-1');
  evidence = await h.module.inspect();
  assert.equal(evidence[0].attempts.length, 2);

  externalBoundary(h);
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 1, 'retries are bounded by maxAttempts');
  evidence = await h.module.inspect();
  assert.equal(evidence[0].attempts.length, 2);
});

test('intentional stop retires pending patterns but keeps accepted history', async () => {
  const h = makeHarness({ outputCooldownMs: 0 });
  await h.module.record(makeEvent({ id: 'evt-accepted', jobId: 'job-1' }));
  await h.module.record(makeEvent({ id: 'evt-pending', jobId: 'job-1' }));
  await h.module.record(makeEvent({ id: 'evt-other', jobId: 'job-2' }));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);

  h.state.branchEntryIds.add('entry-msg-1');
  h.state.receipts.push({
    entryId: 'entry-msg-1',
    batchId: h.state.sent[0].id,
    eventIds: ['evt-accepted'],
  });
  await h.module.safeIdle('external-event');
  await h.module.intentionalStop('job-1');

  const evidence = await h.module.inspect();
  assert.equal(evidence.find((entry) => entry.eventId === 'evt-accepted')?.accepted?.entryId, 'entry-msg-1');
  assert.equal(evidence.find((entry) => entry.eventId === 'evt-pending')?.retired, 'intentional-stop');
  assert.equal(evidence.find((entry) => entry.eventId === 'evt-other')?.retired, undefined);

  externalBoundary(h);
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.length, 2);
  assert.deepEqual(h.state.sent[1].eventIds, ['evt-other']);
});

test('dispose fences before awaits: no send after the fence, retained rows retired', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-1' }));

  let release: () => void = () => {};
  h.store.gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const running = h.module.safeIdle('external-event');
  await flush();
  const disposing = h.module.dispose();
  release();
  await Promise.all([running, disposing]);

  assert.equal(h.state.sent.length, 0);
  const evidence = await h.module.inspect();
  assert.equal(evidence[0].retired, 'runtime-disposed');
  await assert.rejects(
    () => h.module.record(makeEvent({ id: 'evt-2' })),
    isDeliveryError('disposed'),
  );
  h.module.humanInput('interactive');
});

test('foreign sessions and runtimes are rejected; snapshot scope mismatch cannot send', async () => {
  const h = makeHarness();
  await assert.rejects(
    () =>
      h.module.record(
        makeEvent({
          id: 'evt-foreign-session',
          owner: {
            sessionId: 'sess-other',
            runtimeId: 'rt-1',
            anchorEntryId: ANCHOR,
            rootToolCallId: 'tool-1',
          },
        }),
      ),
    isDeliveryError('scope'),
  );
  await assert.rejects(
    () =>
      h.module.record(
        makeEvent({
          id: 'evt-foreign-runtime',
          owner: {
            sessionId: 'sess-1',
            runtimeId: 'rt-other',
            anchorEntryId: ANCHOR,
            rootToolCallId: 'tool-1',
          },
        }),
      ),
    isDeliveryError('scope'),
  );

  await h.module.record(makeEvent({ id: 'evt-valid' }));
  h.state.runtimeId = 'rt-other';
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 0);
});

test('validation and the single-event byte limit refuse invalid starts explicitly', async () => {
  const h = makeHarness();
  await assert.rejects(
    () =>
      h.module.record(
        makeEvent({
          id: 'evt-relative',
          stdoutPath: 'relative/stdout.log',
        }),
      ),
    isDeliveryError('validation'),
  );
  await assert.rejects(
    () => h.module.record(makeEvent({ id: '../evt-bad' })),
    isDeliveryError('validation'),
  );
  await assert.rejects(
    () =>
      h.module.record(
        makeEvent({
          id: 'evt-oversize',
          stdoutPath: `/tmp/${'x'.repeat(9000)}`,
        }),
      ),
    isDeliveryError('oversize'),
  );
  assert.equal((await h.store.list()).length, 0);
});

test('background storage failure is reported through onError without rejecting safeIdle', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-1' }));
  h.store.failNextList = 1;

  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 0);
  assert.equal(h.errors.length, 1);

  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
});

test('inspect is read-only: it spends no permit and consumes no event', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-1' }));
  const first = await h.module.inspect();
  assert.equal(first.length, 1);
  assert.equal(first[0].attempts.length, 0);
  assert.equal(h.state.sent.length, 0);

  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1, 'inspection did not acknowledge the event');
});

test('repeat events coalesce durably by job+coalesceKey+owner with an aggregate count', async () => {
  const h = makeHarness();
  for (let index = 0; index < 64; index += 1) {
    await h.module.record(
      makeEvent({
        id: `evt-repeat-${index}`,
        createdAt: index,
        coalesceKey: 'stdout:READY',
        suppressedCount: 0,
      }),
    );
  }
  const rows = await h.store.list();
  const pending = rows.filter((row) => !row.evidence.accepted && !row.evidence.retired);
  assert.equal(pending.length, 1, 'repeat output occupies one pending slot');
  assert.equal(pending[0].event.id, 'evt-repeat-63', 'the newest event is kept');
  assert.equal(pending[0].event.suppressedCount, 63);
  assert.equal(
    rows.filter((row) => row.evidence.retired === 'coalesced').length,
    63,
    'superseded rows are retained as coalesced evidence',
  );
  assert.equal(rows.length, 64, 'coalescing never deletes history');

  await h.module.record(
    makeEvent({
      id: 'evt-terminal',
      createdAt: 100,
      kind: 'terminal',
      terminal: { status: 'succeeded', exitCode: 0, signal: null, reason: 'exit 0' },
      text: 'cleanup=complete capture=complete',
    }),
  );
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  assert.deepEqual(h.state.sent[0].eventIds, ['evt-terminal', 'evt-repeat-63']);
  assert.ok(h.state.sent[0].content.startsWith('event=evt-terminal'));
  assert.ok(h.state.sent[0].content.includes('coalesced=63'));
  assert.ok(h.state.sent[0].content.includes('stdout=/tmp/pi-delivery-stdout.log'));
  assert.ok(h.state.sent[0].content.includes('stderr=/tmp/pi-delivery-stderr.log'));
});

test('coalescing never rewrites attempted pending evidence', async () => {
  const h = makeHarness();
  await h.module.record(makeEvent({ id: 'evt-first', coalesceKey: 'stdout:READY' }));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);

  await h.module.record(
    makeEvent({ id: 'evt-second', createdAt: 2, coalesceKey: 'stdout:READY' }),
  );
  let rows = await h.store.list();
  const first = rows.find((row) => row.event.id === 'evt-first');
  assert.equal(first?.evidence.attempts.length, 1, 'in-flight evidence is preserved');
  assert.equal(first?.evidence.retired, undefined);
  assert.equal(rows.find((row) => row.event.id === 'evt-second')?.event.suppressedCount, undefined);

  await h.module.record(
    makeEvent({ id: 'evt-third', createdAt: 3, coalesceKey: 'stdout:READY' }),
  );
  rows = await h.store.list();
  assert.equal(rows.find((row) => row.event.id === 'evt-first')?.evidence.attempts.length, 1);
  assert.equal(rows.find((row) => row.event.id === 'evt-first')?.evidence.retired, undefined);
  assert.equal(rows.find((row) => row.event.id === 'evt-second')?.evidence.retired, 'coalesced');
  assert.equal(rows.find((row) => row.event.id === 'evt-third')?.event.suppressedCount, 1);
});

test('coalescing never rewrites accepted evidence', async () => {
  const h = makeHarness({ outputCooldownMs: 0 });
  await h.module.record(makeEvent({ id: 'evt-first', coalesceKey: 'stdout:READY' }));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  acceptBatch(h, h.state.sent[0]);
  await h.module.safeIdle('external-event');
  assert.equal((await h.module.inspect('job-1'))[0].accepted?.batchId, 'batch-0');

  await h.module.record(
    makeEvent({ id: 'evt-second', createdAt: 2, coalesceKey: 'stdout:READY' }),
  );
  const rows = await h.store.list();
  assert.equal(rows.find((row) => row.event.id === 'evt-first')?.evidence.accepted?.batchId, 'batch-0');
  assert.equal(rows.find((row) => row.event.id === 'evt-first')?.evidence.retired, undefined);
  assert.equal(rows.find((row) => row.event.id === 'evt-second')?.event.suppressedCount, undefined);
});

test('terminal at pattern capacity retires the oldest never-attempted pattern as budget-overflow', async () => {
  const h = makeHarness();
  for (let index = 0; index < 64; index += 1) {
    await h.module.record(
      makeEvent({
        id: `evt-pattern-${String(index).padStart(2, '0')}`,
        createdAt: index,
        coalesceKey: `stdout:P${index}`,
      }),
    );
  }
  await h.module.record(
    makeEvent({
      id: 'evt-terminal',
      createdAt: 100,
      kind: 'terminal',
      terminal: { status: 'failed', exitCode: 7, signal: null, reason: 'exit 7' },
      text: 'cleanup=complete capture=complete',
    }),
  );
  const rows = await h.store.list();
  const terminal = rows.find((row) => row.event.id === 'evt-terminal');
  assert.equal(terminal?.evidence.retired, undefined, 'terminal is never rejected or retired');
  assert.equal(terminal?.event.terminal?.status, 'failed');
  assert.equal(terminal?.event.stdoutPath, '/tmp/pi-delivery-stdout.log');
  const overflow = rows.filter((row) => row.evidence.retired === 'budget-overflow');
  assert.equal(overflow.length, 1);
  assert.equal(overflow[0].event.id, 'evt-pattern-00', 'oldest never-attempted pattern is evicted');
  assert.equal(rows.filter((row) => !row.evidence.accepted && !row.evidence.retired).length, 64);

  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 1);
  assert.equal(h.state.sent[0].eventIds[0], 'evt-terminal');
  assert.ok(h.state.sent[0].content.includes('budget_retired=1'));
});

test('terminal at capacity is refused, not appended over budget, when no pending row can be displaced', async () => {
  const h = makeHarness();
  for (let index = 0; index < 64; index += 1) {
    const id = `evt-uncertain-${String(index).padStart(2, '0')}`;
    await h.module.record(makeEvent({ id, createdAt: index, coalesceKey: `stdout:U${index}` }));
    const stored = h.store.records.get(id);
    assert.ok(stored);
    // An attempt already spent may be in flight in the transcript.
    stored.evidence = {
      ...stored.evidence,
      attempts: [{ batchId: 'uncertain-batch', at: 1, wake: true }],
    };
  }
  await assert.rejects(
    () =>
      h.module.record(
        makeEvent({
          id: 'evt-terminal',
          createdAt: 100,
          kind: 'terminal',
          terminal: { status: 'succeeded', exitCode: 0, signal: null, reason: 'exit 0' },
          text: 'cleanup=complete capture=complete',
        }),
      ),
    isDeliveryError('budget'),
  );
  assert.equal(h.store.records.has('evt-terminal'), false, 'the 65th row is never appended');
  const rows = await h.store.list();
  assert.equal(rows.length, 64);
  assert.equal(rows.filter((row) => row.evidence.retired !== undefined).length, 0);
  assert.ok(rows.every((row) => row.evidence.attempts.length === 1), 'attempted evidence is untouched');
});

function terminal(id: string, spawnDepth = 0) {
  return makeEvent({ id, kind: 'terminal', terminal: { status: 'succeeded', exitCode: 0, signal: null, reason: 'natural' },
    owner: { ...makeEvent({ id }).owner, spawnDepth } });
}

async function verifiedSettle(h: Harness) {
  acceptBatch(h, h.state.sent.at(-1)!);
  h.module.settled({ aborted: false, notificationInitiatedRun: true, outcome: 'completed' });
  await h.module.safeIdle('external-settle');
}

test('derived depth/budget hold does not delay independent terminal; genuine input resumes old causes', async () => {
  const h = makeHarness({ maxBatchBytes: 350 });
  await h.module.record(terminal('depth-four', 4));
  for (let i = 0; i < 6; i++) {
    await h.module.record(terminal(`derived-${i}`, 3));
    await h.module.safeIdle('external-event');
    assert.deepEqual(h.state.sent.at(-1)?.eventIds, [`derived-${i}`]);
    assert.equal(h.state.sent.at(-1)?.spawnDepth, 4);
    await verifiedSettle(h);
  }
  await h.module.record(terminal('derived-seven', 1));
  await h.module.record(terminal('independent'));
  await h.module.safeIdle('external-event');
  assert.deepEqual(h.state.sent.at(-1)?.eventIds, ['independent']);
  assert.equal(h.state.sent.at(-1)?.spawnDepth, 1);
  await verifiedSettle(h);
  assert.equal(h.state.sent.length, 7);
  assert.deepEqual(await h.module.held?.(), { count: 2, reason: 'wake chain limit — reply to resume' });
  h.module.humanInput('interactive');
  await h.module.safeIdle('external-settle');
  assert.equal(h.state.sent.at(-1)?.spawnDepth, 1);
});

test('repeat spill stays held across successful settles, including when its key coalesces again', async () => {
  const h = makeHarness({ maxBatchBytes: 400, outputCooldownMs: 0 });
  await h.module.record({ ...terminal('terminal-a'), text: 't'.repeat(180), createdAt: 1 });
  await h.module.record({ ...terminal('terminal-b'), text: 't'.repeat(180), createdAt: 2 });
  await h.module.record(makeEvent({ id: 'repeat-a', coalesceKey: 'stdout:NOISY', text: 'n'.repeat(180) }));
  await h.module.safeIdle('external-event');
  assert.deepEqual(h.state.sent.at(-1)?.eventIds, ['terminal-a']);
  await verifiedSettle(h);
  assert.deepEqual(h.state.sent.at(-1)?.eventIds, ['terminal-b']);
  await verifiedSettle(h);
  await h.module.record(makeEvent({ id: 'repeat-b', coalesceKey: 'stdout:NOISY' }));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 2);
  assert.equal(h.store.records.get('repeat-b')?.event.suppressedCount, 1);
  assert.match((await h.module.held?.())?.reason ?? '', /repeat spill/);
});

test('fourth repeat wake for a job is held but its terminal is sent immediately', async () => {
  const h = makeHarness({ outputCooldownMs: 0 });
  for (let i = 0; i < 3; i++) {
    await h.module.record(makeEvent({ id: `repeat-${i}`, coalesceKey: 'stdout:NOISY' }));
    await h.module.safeIdle('external-event');
    await verifiedSettle(h);
  }
  await h.module.record(makeEvent({ id: 'repeat-limit', coalesceKey: 'stdout:NOISY' }));
  await h.module.record(terminal('terminal-after-repeat'));
  await h.module.safeIdle('external-event');
  assert.equal(h.state.sent.length, 4);
  assert.deepEqual(h.state.sent.at(-1)?.eventIds, ['terminal-after-repeat']);
  await verifiedSettle(h);
  assert.match((await h.module.held?.())?.reason ?? '', /repeat wake limit/);
});
