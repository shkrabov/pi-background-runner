import { readFileSync } from 'node:fs';
import path from 'node:path';

export interface ProcessConfig { maxRunning: number; retentionDays: number; maxStorageBytes: number }
export const DEFAULT_CONFIG: ProcessConfig = { maxRunning: 16, retentionDays: 7, maxStorageBytes: 1024 ** 3 };
/** Global trusted config only. Invalid config disables launches AND deletion. */
export function loadConfig(agentDir: string): ProcessConfig {
  const file = path.join(agentDir, 'processes-local.json');
  let raw: unknown;
  try { raw = JSON.parse(readFileSync(file, 'utf8')); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return { ...DEFAULT_CONFIG }; throw new Error(`Invalid ${file}: ${String(error)}`); }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw new Error(`Invalid ${file}: expected object`);
  const config = { ...DEFAULT_CONFIG };
  for (const [key, value] of Object.entries(raw)) {
    const max = key === 'maxRunning' ? 1024 : key === 'retentionDays' ? 36500 : Number.MAX_SAFE_INTEGER;
    if (!Object.hasOwn(config, key) || !Number.isSafeInteger(value) || value < 1 || value > max) throw new Error(`Invalid ${file}: ${key} must be an integer in 1..${max}`);
    config[key as keyof ProcessConfig] = value;
  }
  return config;
}
