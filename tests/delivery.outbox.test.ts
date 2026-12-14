import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
  FileOutboxStore,
  OutboxCorruptError,
  OutboxMissingEventError,
  eventFileName,
  resolveRuntimeOutboxDir,
} from '../src/outbox.ts';
import { createDeliveryModule } from '../src/delivery.ts';
import type {
  DeliveryBatch,
  DeliveryPort,
  Evidence,
  HostSnapshot,
  ProcessEvent,
  TranscriptReceipt,
} from '../src/delivery-contract.ts';

async function tempDir(t: TestContext): Promise<string> {
  const directory = await mkdtemp(path.join(os.tmpdir(), 'pi-delivery-outbox-'));
  t.after(async () => {
    await rm(directory, { recursive: true, force: true });
  });
  return directory;
}

function makeEvent(overrides: Partial<ProcessEvent> & { id: string }): ProcessEvent {
  const base: ProcessEvent = {
    schema: 1,
    id: overrides.id,
    jobId: 'job-1',
    owner: {
      sessionId: 'sess-1',
      runtimeId: 'rt-1',
      anchorEntryId: 'entry-anchor',
      rootToolCallId: 'tool-1',
    },
    createdAt: 1000,
    kind: 'pattern',
    notify: 'turn',
    stdoutPath: '/tmp/pi-outbox-stdout.log',
    stderrPath: '/tmp/pi-outbox-stderr.log',
    text: 'ready',
  };
  return {
    ...base,
    ...overrides,
    owner: { ...base.owner, ...(overrides.owner ?? {}) },
  };
}

interface FakeState {
  sessionId: string;
  runtimeId: string;
  idle: boolean;
  pendingMessages: boolean;
  branchEntryIds: Set<string>;
  receipts: TranscriptReceipt[];
  sent: DeliveryBatch[];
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
    this.state.sent.push(structuredClone(batch));
  }
}

function makeState(overrides: Partial<FakeState> = {}): FakeState {
  return {
    sessionId: 'sess-1',
    runtimeId: 'rt-1',
    idle: true,
    pendingMessages: false,
    branchEntryIds: new Set(['entry-anchor']),
    receipts: [],
    sent: [],
    ...overrides,
  };
}

test('writes private 0600 files in a 0700 directory, atomically', async (t) => {
  const directory = await tempDir(t);
  const store = new FileOutboxStore(directory);
  await store.append(makeEvent({ id: 'evt-1' }));

  const file = path.join(directory, eventFileName('evt-1'));
  assert.equal((await stat(directory)).mode & 0o777, 0o700);
  assert.equal((await stat(file)).mode & 0o777, 0o600);

  const names = await readdir(directory);
  assert.deepEqual(names.sort(), ['active.json', eventFileName('evt-1'), 'job-job-1.index'].sort());
  for (const name of names) assert.equal((await stat(path.join(directory, name))).mode & 0o777, 0o600);
  assert.equal(
    names.some((name) => name.includes('.tmp-')),
    false,
    'atomic writes must not leave temp files',
  );

  const records = await store.list();
  assert.equal(records.length, 1);
  assert.equal(records[0].event.id, 'evt-1');
  assert.equal(records[0].evidence.attempts.length, 0);
});

test('append is idempotent and updateEvidence rewrites only evidence', async (t) => {
  const directory = await tempDir(t);
  const store = new FileOutboxStore(directory);
  const event = makeEvent({ id: 'evt-1' });
  await store.append(event);
  const first = (await store.list())[0];
  await store.append(event);
  const second = (await store.list())[0];
  assert.equal(second.evidence.recordedAt, first.evidence.recordedAt);

  const evidence: Evidence = {
    ...first.evidence,
    attempts: [{ batchId: 'batch-0', at: 42, wake: true }],
    accepted: { entryId: 'entry-1', batchId: 'batch-0', at: 43 },
  };
  await store.updateEvidence('evt-1', evidence);
  const updated = (await store.list())[0];
  assert.equal(updated.event.id, 'evt-1');
  assert.deepEqual(updated.event, event);
  assert.equal(updated.evidence.attempts.length, 1);
  assert.equal(updated.evidence.accepted?.entryId, 'entry-1');
  assert.equal((await stat(path.join(directory, eventFileName('evt-1')))).mode & 0o777, 0o600);
});

test('missing and corrupt records fail explicitly, never silently', async (t) => {
  const directory = await tempDir(t);
  const store = new FileOutboxStore(directory);

  await assert.rejects(
    () =>
      store.updateEvidence('evt-missing', {
        eventId: 'evt-missing',
        recordedAt: 1,
        attempts: [],
      }),
    (error: unknown) => error instanceof OutboxMissingEventError,
  );

  await writeFile(path.join(directory, eventFileName('evt-bad')), '{not json', { mode: 0o600 });
  await assert.rejects(
    () => store.list(),
    (error: unknown) =>
      error instanceof OutboxCorruptError && error.code === 'outbox-corrupt',
  );
});

test('resolveRuntimeOutboxDir rejects traversal and relative roots', () => {
  assert.equal(
    resolveRuntimeOutboxDir({
      stateRoot: '/state',
      sessionId: 'sess-1',
      runtimeId: 'rt-1',
    }),
    path.join('/state', 'process-jobs', 'sess-1', 'rt-1', 'delivery'),
  );
  assert.throws(
    () =>
      resolveRuntimeOutboxDir({
        stateRoot: '/state',
        sessionId: '../escape',
        runtimeId: 'rt-1',
      }),
    (error: unknown) =>
      error instanceof Error && 'code' in error && error.code === 'outbox-unsafe-path',
  );
  assert.throws(
    () =>
      resolveRuntimeOutboxDir({
        stateRoot: 'relative/state',
        sessionId: 'sess-1',
        runtimeId: 'rt-1',
      }),
    (error: unknown) =>
      error instanceof Error && 'code' in error && error.code === 'outbox-unsafe-path',
  );
});

test('a reopened runtime retires old pending rows and never replays them', async (t) => {
  const directory = await tempDir(t);
  const state = makeState();
  const port = new FakePort(state);

  const first = createDeliveryModule({
    port,
    store: new FileOutboxStore(directory),
    sessionId: 'sess-1',
    runtimeId: 'rt-1',
  });
  await first.record(makeEvent({ id: 'evt-old' }));
  // Simulate a crash: no dispose(), no retirement writes.
  assert.equal(state.sent.length, 0);

  state.runtimeId = 'rt-2';
  const second = createDeliveryModule({
    port,
    store: new FileOutboxStore(directory),
    sessionId: 'sess-1',
    runtimeId: 'rt-2',
  });
  await second.safeIdle('external-event');
  assert.equal(state.sent.length, 0);
  const oldEvidence = await second.inspect('job-1');
  assert.equal(oldEvidence.length, 1);
  assert.equal(oldEvidence[0].retired, 'runtime-disposed');

  await second.record(
    makeEvent({
      id: 'evt-new',
      owner: {
        sessionId: 'sess-1',
        runtimeId: 'rt-2',
        anchorEntryId: 'entry-anchor',
        rootToolCallId: 'tool-2',
      },
    }),
  );
  await second.safeIdle('external-event');
  assert.equal(state.sent.length, 1);
  assert.deepEqual(state.sent[0].eventIds, ['evt-new']);
});

test('dispose retires pending rows durably and a later module still does not replay', async (t) => {
  const directory = await tempDir(t);
  const state = makeState();
  const port = new FakePort(state);
  const first = createDeliveryModule({
    port,
    store: new FileOutboxStore(directory),
    sessionId: 'sess-1',
    runtimeId: 'rt-1',
  });
  await first.record(makeEvent({ id: 'evt-1' }));
  await first.dispose();

  const stored = JSON.parse(
    await readFile(path.join(directory, eventFileName('evt-1')), 'utf8'),
  ) as { evidence: Evidence };
  assert.equal(stored.evidence.retired, 'runtime-disposed');

  const second = createDeliveryModule({
    port,
    store: new FileOutboxStore(directory),
    sessionId: 'sess-1',
    runtimeId: 'rt-1',
  });
  await second.safeIdle('external-event');
  assert.equal(state.sent.length, 0);
});

test('coalesced and budget-overflow retirement reasons round-trip through disk', async (t) => {
  const directory = await tempDir(t);
  const store = new FileOutboxStore(directory);
  await store.append(makeEvent({ id: 'evt-coalesced' }));
  await store.append(makeEvent({ id: 'evt-overflow' }));
  const rows = await store.list();
  const byId = new Map(rows.map((row) => [row.event.id, row]));
  await store.updateEvidence('evt-coalesced', {
    ...byId.get('evt-coalesced')!.evidence,
    retired: 'coalesced',
  });
  await store.updateEvidence('evt-overflow', {
    ...byId.get('evt-overflow')!.evidence,
    retired: 'budget-overflow',
  });

  const reopened = await new FileOutboxStore(directory).listJob('job-1');
  assert.equal(
    reopened.find((row) => row.event.id === 'evt-coalesced')?.evidence.retired,
    'coalesced',
  );
  assert.equal(
    reopened.find((row) => row.event.id === 'evt-overflow')?.evidence.retired,
    'budget-overflow',
  );
});

test('an unknown retirement reason is reported as corrupt, never silently accepted', async (t) => {
  const directory = await tempDir(t);
  const event = makeEvent({ id: 'evt-unknown-retired' });
  await writeFile(
    path.join(directory, eventFileName(event.id)),
    JSON.stringify({
      event,
      evidence: {
        eventId: event.id,
        recordedAt: 1,
        attempts: [],
        retired: 'future-reason',
      },
    }),
    { mode: 0o600 },
  );
  await assert.rejects(
    () => new FileOutboxStore(directory).list(),
    (error: unknown) =>
      error instanceof OutboxCorruptError &&
      error.code === 'outbox-corrupt' &&
      error.message.includes('evidence.retired'),
  );
});

test('a crash reopen keeps coalesced and budget-overflow evidence and replays nothing', async (t) => {
  const directory = await tempDir(t);
  const state = makeState();
  const port = new FakePort(state);
  const first = createDeliveryModule({
    port,
    store: new FileOutboxStore(directory),
    sessionId: 'sess-1',
    runtimeId: 'rt-1',
  });
  for (let index = 0; index < 63; index += 1) {
    await first.record(
      makeEvent({ id: `evt-repeat-${index}`, createdAt: index, coalesceKey: 'stdout:READY' }),
    );
  }
  for (let index = 0; index < 63; index += 1) {
    await first.record(
      makeEvent({
        id: `evt-pattern-${String(index).padStart(2, '0')}`,
        jobId: 'job-2',
        createdAt: index + 100,
        coalesceKey: `stdout:P${index}`,
      }),
    );
  }
  await first.record(
    makeEvent({
      id: 'evt-terminal',
      jobId: 'job-2',
      createdAt: 1000,
      kind: 'terminal',
      terminal: { status: 'succeeded', exitCode: 0, signal: null, reason: 'exit 0' },
    }),
  );
  // Simulate a crash: no dispose(), so pending rows are adopted by the next runtime.
  const second = createDeliveryModule({
    port,
    store: new FileOutboxStore(directory),
    sessionId: 'sess-1',
    runtimeId: 'rt-1',
  });
  await second.safeIdle('external-event');
  assert.equal(state.sent.length, 0, 'a reopened runtime never replays retained events');
  const evidence = [...await second.inspect('job-1'), ...await second.inspect('job-2')];
  assert.equal(
    evidence.filter((item) => item.retired === 'coalesced').length,
    62,
    'repeat history keeps its coalesced reason',
  );
  assert.equal(
    evidence.filter((item) => item.retired === 'budget-overflow').length,
    1,
    'terminal-priority eviction keeps its reason',
  );
  assert.ok(evidence.filter((item) => item.retired === 'runtime-disposed').length > 0);
});
