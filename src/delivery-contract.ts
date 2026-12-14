/** Runtime-to-host delivery and transcript evidence contracts. */
export type EventId = string;
export type JobId = string;
export type EntryId = string;
export type NotifyMode = 'turn' | 'context' | 'off';
export interface DeliveryOwner {
  sessionId: string;
  runtimeId: string;
  /** Persisted outer assistant tool-call entry (also for nested codemode calls). */
  anchorEntryId: EntryId;
  rootToolCallId: string;
  spawnDepth?: number;
  spawnEpoch?: number;
}
export interface ProcessEvent {
  schema: 1;
  id: EventId;
  jobId: JobId;
  owner: DeliveryOwner;
  createdAt: number;
  kind: 'pattern' | 'terminal' | 'diagnostic';
  notify: NotifyMode;
  stdoutPath: string;
  stderrPath: string;
  /** Already sanitized bounded fields, never arbitrary full logs. */
  text: string;
  pattern?: string;
  stream?: 'stdout' | 'stderr';
  code?: string;
  critical?: boolean;
  terminal?: { status: string; exitCode: number | null; signal: string | null; reason: string };
  /** Stable stream+literal identity for bounded repeat coalescing; not excerpt text. */
  coalesceKey?: string;
  suppressedCount?: number;
}
export interface Evidence {
  eventId: EventId;
  recordedAt: number;
  attempts: ReadonlyArray<{ batchId: string; at: number; wake: boolean }>;
  accepted?: { entryId: EntryId; batchId: string; at: number };
  /** Persisted entry, not proof of a response or of model action. */
  inBranch?: { entryId: EntryId; via: 'notification' | 'tool_result'; at: number };
  postEntryAssistantCompleted?: boolean;
  inCurrentBranch?: boolean;
  /** Observational stages, not semantic consumption acknowledgements. */
  contextObservedAt?: number;
  providerPayloadObservedAt?: number;
  action?: { toolCallId: string; description: string; at: number };
  retired?: 'branch-diverged' | 'runtime-disposed' | 'intentional-stop' | 'unwatched' | 'coalesced' | 'budget-overflow';
}
export interface TranscriptReceipt {
  entryId: EntryId;
  batchId: string;
  eventIds: readonly EventId[];
  via?: 'tool_result';
  completed?: boolean;
  /** A receipt still projected into model context if not already followed by a response. */
  visible?: boolean;
}
export interface HostSnapshot {
  sessionId: string;
  runtimeId: string;
  idle: boolean;
  pendingMessages: boolean;
  /** Full active ancestry, NOT compacted model context or all-tree entries. */
  branchEntryIds: ReadonlySet<EntryId>;
  receipts: readonly TranscriptReceipt[];
}
export interface DeliveryBatch {
  id: string;
  eventIds: readonly EventId[];
  /** Complete model-facing ID/status/log-path text <=8192 UTF-8 bytes. */
  content: string;
  triggerTurn: boolean;
  spawnDepth?: number;
}
export interface DeliveryPort {
  /** Fresh snapshot only; never retain a ctx across disposal/reload. */
  snapshot(): HostSnapshot;
  /** Read only when composing a notification, never persist output in event rows. */
  failurePreview?(event: ProcessEvent): string;
  /** Extension API returns void: successful return is NOT an acceptance receipt.
   * Always custom messages, always deliverAs: followUp, never steering.
   * No await between final snapshot guard and this synchronous enqueue/start call.
   */
  send(batch: DeliveryBatch): void;
}
export interface OutboxStore {
  /** Runtime supplies durable storage; serialize with metadata updates. */
  append(event: ProcessEvent): Promise<void>;
  list(): Promise<readonly { event: ProcessEvent; evidence: Evidence }[]>;
  listJob?(jobId: JobId, limit?: number): Promise<readonly { event: ProcessEvent; evidence: Evidence }[]>;
  findEvent?(jobId: JobId, eventId: EventId): Promise<ProcessEvent | undefined>;
  hasEvent?(id: EventId): Promise<boolean>;
  retireAnchor?(anchor: EntryId): Promise<void>;
  isAnchorRetired?(anchor: EntryId): Promise<boolean>;
  updateEvidence(eventId: EventId, evidence: Evidence): Promise<void>;
}
export interface DeliveryModule {
  /** Persists BEFORE any dispatch; duplicate event IDs are idempotent. */
  record(event: ProcessEvent): Promise<void>;
  /** Called by trusted adapter: interactive, or RPC explicitly trusted by host policy.
   * Observed input is not evidence that the prompt wasn't handled by another extension.
   * Only valid owners can release hold; extension source never releases it.
   */
  humanInput(source: 'interactive' | 'trusted-rpc'): void;
  settled(event: { aborted: boolean; notificationInitiatedRun: boolean; outcome?: 'completed' | 'aborted' | 'error' }): void;
  /** Reconcile persisted receipts before any idle-only dispatch. */
  safeIdle(reason: 'external-event' | 'external-settle' | 'operation-finished'): Promise<void>;
  /** Irreversible for delivery, not process control authority. */
  branchChanged(): Promise<void>;
  /** Retire all pending events for job, including pending patterns; don't erase history. */
  intentionalStop(jobId: JobId, reason?: 'intentional-stop' | 'unwatched'): Promise<void>;
  /** Read-only. Inspect is NEVER an event acknowledgement or permit rearm. */
  inspect(jobId?: JobId): Promise<readonly Evidence[]>;
  events?(jobId: JobId): Promise<readonly { event: ProcessEvent; evidence: Evidence }[]>;
  findEvent?(jobId: JobId, eventId: EventId): Promise<ProcessEvent | undefined>;
  causalEpoch?(): number;
  held?(): Promise<{ count: number; reason: string } | undefined>;
  /** Fence synchronously BEFORE first await; await pending writes, not host ctx calls. */
  dispose(): Promise<void>;
}
