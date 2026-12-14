/**
 * Small typed error surface for the runtime. The Pi adapter can branch on
 * `code` without parsing messages; a rejected start never masquerades as a
 * workload failure.
 */
export type RuntimeErrorCode =
  | 'invalid_request'
  | 'invalid_options'
  | 'capacity'
  | 'aborted'
  | 'prelaunch_fs'
  | 'procfs_unavailable'
  | 'cleanup_unverified'
  | 'spawn_failed'
  | 'unknown_job'
  | 'shutting_down';

export class RuntimeError extends Error {
  readonly code: RuntimeErrorCode;
  readonly details?: Record<string, unknown>;

  constructor(code: RuntimeErrorCode, message: string, details?: Record<string, unknown>) {
    super(message);
    this.name = 'RuntimeError';
    this.code = code;
    if (details) this.details = details;
  }
}
