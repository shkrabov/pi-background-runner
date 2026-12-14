// Last-resort cleanup after node:test exits. Never adopt production persisted PIDs.
// Authority is a fresh /proc environment marker unique to this isolated run plus
// a verified PID starttime. Every workload here inherits that marker.
import { readFile, readdir } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
const root=process.argv[2];
if(!/^\/tmp\/pi-processes-host-[a-zA-Z0-9]+$/.test(root??'')) throw Error('unsafe cleanup root');
async function info(pid) {
  const s=await readFile(`/proc/${pid}/stat`,'utf8');
  const f=s.slice(s.lastIndexOf(')')+2).trim().split(/\s+/);
  return {state:f[0],start:f[19]};
}
const leftovers=[];
for(const name of await readdir('/proc')) {
  if(!/^\d+$/.test(name)||Number(name)===process.pid) continue;
  try {
    const env=await readFile(`/proc/${name}/environ`,'utf8');
    if(!env.split('\0').includes(`HOST_TEST_ROOT=${root}`)) continue;
    const identity=await info(name); if(identity.state==='Z') continue;
    leftovers.push({pid:Number(name),...identity});
  } catch(e) { if(!['ENOENT','ESRCH','EACCES'].includes(e.code)) throw e; }
}
for(const p of leftovers) {
  try { if((await info(p.pid)).start===p.start) process.kill(p.pid,'SIGKILL'); }
  catch(e) { if(!['ENOENT','ESRCH'].includes(e.code)) throw e; }
}
if(leftovers.length) {
  console.error(`Host acceptance fallback killed ${leftovers.length} surviving owned process(es): ${leftovers.map(p=>p.pid).join(', ')}`);
  await delay(50);
  process.exitCode=1; // Cleanup saved the machine, not the failed acceptance gate.
}
