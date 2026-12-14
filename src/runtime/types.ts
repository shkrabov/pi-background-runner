export type ExecutionState = 'starting' | 'running' | 'succeeded' | 'failed' | 'stopped' | 'timed_out' | 'unknown';
export type CaptureStatus = 'complete' | 'incomplete' | 'unknown';
export type CleanupStatus = 'complete' | 'incomplete' | 'unknown' | 'not_needed';
export type Stream = 'stdout' | 'stderr';
export interface StartRequest {
  id: string;
  command: string;
  cwd: string;
  label?: string;
  timeoutMs?: number;
  patterns?: string[];
  repeat?: boolean;
  cooldownMs?: number;
  jobDir: string;
}
export interface JobRecord {
  id: string; runtimeId: string; sessionId: string;
  command: string; cwd: string; label?: string;
  acceptedAt: number; startedAt: number; endedAt: number | null;
  /** Absolute wall-clock deadline from acceptance; null means no deadline. */
  deadlineAt?: number | null;
  state: ExecutionState;
  exitCode: number | null; signal: string | null;
  cause: 'natural' | 'stop' | 'timeout' | 'signal' | null;
  pid: number | null; pgid: number | null;
  logs: { stdout: string; stderr: string };
  capture: {
    transport: 'pipe'; status: CaptureStatus;
    paused?: string;
    bytes: { stdout: number; stderr: number };
    discarded: { stdout: number; stderr: number };
    diagnostics: Array<{ stream: string; code: string; atOffset: number; at: number }>;
  };
  cleanup: { status: CleanupStatus; ms?: number; membersAtStart?: number; membersLeft?: number; escaped?: number[] };
  crashCleanup: 'armed' | 'unavailable';
  control: { available: boolean; reason?: string };
  pendingEvents: number;
}
export interface JobEvent {
  id: string; jobId: string; kind: 'pattern' | 'diagnostic' | 'terminal'; at: number;
  stream?: Stream; pattern?: string; excerpt?: string; excerptTruncated?: boolean;
  suppressedCount?: number; code?: string;
  record: JobRecord;
}
export interface StartHooks {
  onEvent(event: JobEvent): void;
  onTerminal?(record: JobRecord): void;
  signal?: AbortSignal;
}
export interface InspectOptions { tailLines?: number; stream?: Stream | 'both'; maxBytes?: number }
export interface InspectedJob extends JobRecord { preview?: { stdout?: string; stderr?: string; truncated: boolean } }
export interface ProcessManager {
  start(request: StartRequest, hooks: StartHooks): Promise<JobRecord>;
  inspect(id?: string, options?: InspectOptions): Promise<InspectedJob[]>;
  stop(id: string): Promise<JobRecord>;
  shutdown(): Promise<{ ms: number; jobs: Array<{ id: string; cleanup: CleanupStatus }> }>;
}
export interface ManagerOptions {
  maxRunning?: number;
  verifyLaunch?: () => void;
  storagePressure?: () => Promise<string | undefined>;
  onStorageChange?: (record: JobRecord, reason?: string) => void;
  sessionId: string;
  runtimeId: string;
  /** Private runtime directory, parent creates lazily. */
  runtimeDir: string;
  stopGraceMs?: number;
  killWaitMs?: number;
  drainIdleMs?: number;
  /** Optional crash watchdog; default enabled if available. No cgroup required. */
  watchdog?: boolean;
}
