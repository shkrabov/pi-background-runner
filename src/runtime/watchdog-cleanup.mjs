/** Called only by watchdog.sh on EOF. No separate ps/awk signal path. */
import fs from 'node:fs';
import { registerHooks, stripTypeScriptTypes } from 'node:module';

// Node refuses automatic TS stripping inside node_modules. Load only our
// adjacent verifier, which uses built-ins and type-only imports. No Pi loader
// or project modules are needed in this short-lived process.
const verifier = new URL('./proc.ts', import.meta.url);
const hooks = registerHooks({
  load(url, context, next) {
    if (url !== verifier.href) return next(url, context);
    const source = stripTypeScriptTypes(fs.readFileSync(verifier, 'utf8'));
    return { format: 'module', source, shortCircuit: true };
  },
});
const { cleanupGroup } = await import(verifier.href);
hooks.deregister();

const registry = fs.readFileSync(process.argv[2], 'utf8');
await Promise.all(registry.trim().split('\n').map(async line => {
  const match = /^(\d+)\|([a-f0-9]{32})\|(?:(\d+):(\d+))?$/.exec(line);
  if (!match) return;
  const pgid = Number(match[1]);
  if (!Number.isSafeInteger(pgid) || pgid <= 1) return;
  const tokens = new Map();
  if (match[3] === match[1] && match[4]) tokens.set(pgid, match[4]);
  const result = await cleanupGroup({
    pgid, graceMs: 100, killWaitMs: 500,
    identity: { markerVar: 'PI_PROCESSES_LOCAL_JOB_TOKEN', markerValue: match[2], tokens },
  });
  fs.appendFileSync(process.argv[3], `group=${pgid} cleanup=${result.status}\n`, { mode: 0o600 });
}));
