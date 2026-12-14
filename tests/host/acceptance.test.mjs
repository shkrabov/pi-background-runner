import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile, writeFile, readdir, stat } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { createHostFixture, call, deferred, eventually, contains, textParts } from './fixture.mjs';

// No production policy is implemented here: every operation is a model-issued real
// host tool call (or actual codemode call); durable filesystem reads are observers.
let callNumber=0;
const q=s=>`'${s.replaceAll("'", "'\\''")}'`;
const terminal=r=>!['starting','running'].includes(r.state);
function records(value) {
  if(!value||typeof value!=='object') return [];
  if(typeof value.id==='string' && typeof value.state==='string' && ((value.logs?.stdout && value.logs?.stderr)||(value.stdoutPath&&value.stderrPath))) return [{...value,
    logs:value.logs??{stdout:value.stdoutPath,stderr:value.stderrPath},
    cleanup:value.cleanup??{status:value.cleanupStatus},control:value.control??{available:value.controlAvailable}}];
  return Object.values(value).flatMap(records);
}
async function invoke(h,name,args) {
  await h.idle();
  const id=`accept-${++callNumber}`;
  h.provider.plan({content:[call(name,args,id)]});
  await h.human(`offline acceptance ${id}`); await h.idle();
  const result=h.toolResults(name).find(r=>r.toolCallId===id);
  assert(result,`real ${name} transcript result missing: ${JSON.stringify({id,plansLeft:h.provider.plans.length,requests:h.provider.requests.map(r=>({index:r.index,last:r.messages.at(-1)})),toolEvents:h.events.filter(e=>e.type==='tool_execution_end'),entries:h.entries().slice(-8)})}`);
  assert.equal(result.isError,false,textParts(result));
  const observed=h.events.find(e=>e.type==='tool_execution_end'&&e.toolCallId===id)?.result;
  if(name.startsWith('process_')) assert(observed?.structuredContent!==undefined,`${name} must return structuredContent at host execution boundary`);
  // Host deliberately persists model text/details, not structuredContent. Keep
  // the real transcript content and independently observed execution data.
  return {...result,structuredContent:observed?.structuredContent};
}
function record(result) {
  const found=[...new Map(records(result.structuredContent).map(r=>[r.id,r])).values()];
  assert.equal(found.length,1,`expected one structured JobRecord: ${JSON.stringify(result.structuredContent)}`);
  return found[0];
}
function visible(result,r,{end=false}={}) {
  const text=textParts(result);
  for(const field of [r.id,r.logs.stdout,r.logs.stderr]) assert(text.includes(field),`missing model-visible ${field}: ${text}`);
  assert(path.isAbsolute(r.logs.stdout)&&path.isAbsolute(r.logs.stderr));
  if(end) {
    assert(text.includes(r.state),`terminal state absent: ${text}`);
    assert.match(text,/exit|signal|reason|cause/i,'explicit terminal cause fields required');
  }
}
async function meta(r) { return JSON.parse(await readFile(path.join(path.dirname(r.logs.stdout),'meta.json'),'utf8')); }
async function ended(r) { let current; await eventually(async()=>{current=await meta(r); return terminal(current);},{description:`terminal metadata ${r.id}`,timeoutMs:8000}); return current; }
const notices=(h,id)=>h.customEntries().filter(e=>textParts(e).includes(id));
const noticeIds=entries=>entries.flatMap(e=>e.details?.eventIds??[]);
async function delivered(h,id) {
  await eventually(()=>notices(h,id).length>0,{description:`notification ${id}`,timeoutMs:8000});
  await h.idle(); return notices(h,id);
}
async function gated(h,name,{wake_on,patterns=[],prefix=''}={}) {
  const release=path.join(h.cwd,`release-${name}`);
  const result=await invoke(h,'process_start',{command:`${prefix}while [ ! -f ${q(release)} ]; do sleep 0.02; done; exit 0`,...(wake_on ? {wake_on} : {}),patterns,label:name});
  const r=record(result); visible(result,r);
  return {r,result,release:()=>writeFile(release,'go')};
}
function assertDelivery(h) {
  for(const s of h.sends.filter(s=>s.message.customType!=='foreign-fixture')) {
    assert.equal(s.options?.deliverAs,'followUp','normal notifications never steer');
    assert.equal(s.idle,true,'never enqueue plugin events while host busy');
    assert(Buffer.byteLength(textParts(s.message))<=8192,'bounded notification bytes');
  }
  const prompts=h.provider.requests.map(r=>r.system);
  assert(prompts.length>0); assert(prompts.every(p=>p===h.initialSystemPrompt),'no system prompt mutation beyond pre-registered tool metadata');
  for(const request of h.provider.requests) {
    assert.deepEqual(request.payload.messages,request.messages,'no provider payload rewriting');
  }
}
async function fixture(t,options={}) {
  const h=await createHostFixture(options);
  t.after(()=>h.dispose());
  return h;
}
async function alive(pid) {
  try { const s=await readFile(`/proc/${pid}/stat`,'utf8'); return s.slice(s.lastIndexOf(')')+2).split(' ')[0]!=='Z'; }
  catch(e) { if(e.code==='ENOENT') return false; throw e; }
}
async function filesBelow(dir) {
  let entries; try { entries=await readdir(dir,{withFileTypes:true}); } catch(e) { if(e.code==='ENOENT') return []; throw e; }
  return (await Promise.all(entries.map(e=>e.isDirectory()?filesBelow(path.join(dir,e.name)):path.join(dir,e.name)))).flat();
}
async function durableRows(r) {
  const files=await filesBelow(path.dirname(path.dirname(r.logs.stdout)));
  const values=await Promise.all(files.filter(p=>p.endsWith('.json')).map(async p=>{
    try { return JSON.parse(await readFile(p,'utf8')); } catch(e) { if(e.code==='ENOENT') return {}; throw e; }
  }));
  return values.filter(v=>v.event?.id&&v.evidence?.eventId===v.event.id);
}

test('production: real factory discovery, quiet receipts, schemas, status/log visibility and wake policies', {timeout:30000},async t=>{
  const h=await fixture(t);
  const defs=h.resourceLoader.getExtensions().extensions.flatMap(e=>[...e.tools.values()].map(t=>t.definition));
  for(const name of ['process_start','process_wait','process_inspect','process_stop']) {
    const d=defs.find(d=>d.name===name); assert(d,`${name} registered by production factory`); assert(d.outputSchema,`${name} outputSchema`);
  }
  const n=h.provider.requests.length;
  const released=await gated(h,'quiet-receipt');
  const {result}=released;
  await released.release();
  const r=record(result); visible(result,r); await ended(r);
  const ns=await delivered(h,r.id); assert(ns.length); assert.equal(h.provider.requests.length,n+3,'one external tool turn followed by one idle wake');
  assert(ns.every(e=>noticeIds([e]).length>0),'stable eventIds in transcript details');
  for(const e of ns) visible(e,{...r,state:'succeeded'},{end:true});
  for(const stream of ['stdout','stderr']) { assert.equal((await stat(r.logs[stream])).size,0); assert.equal((await stat(r.logs[stream])).mode&0o777,0o600); }
  assert.equal((await stat(path.dirname(r.logs.stdout))).mode&0o777,0o700);
  const inspected=await invoke(h,'process_inspect',{id:r.id}); const inspectedRecord=record(inspected); visible(inspected,inspectedRecord,{end:true}); assert.equal(inspectedRecord.exitCode,0);
  const stopped=await invoke(h,'process_stop',{id:r.id}); visible(stopped,record(stopped),{end:true});
  const off=record(await invoke(h,'process_start',{command:'exit 7',wake_on:[]}));
  const failed=await ended(off); assert.equal(failed.state,'failed'); assert.equal(failed.exitCode,7);
  await delay(100); assert.equal(notices(h,off.id).length,0,'off has no automatic message');
  const failureInspect=await invoke(h,'process_inspect',{id:off.id}); visible(failureInspect,record(failureInspect),{end:true});
  assertDelivery(h);
});

test('production: actual codemode returns nested process data, not receipt text', {timeout:20000},async t=>{
  const h=await fixture(t,{codemode:true});
  const result=await invoke(h,'codemode',{code:'const r=await tools.process_start({command:"exit 0",wake_on:[]}); text(r);'});
  const rendered=textParts(result);
  // Actual builtin codemode wraps script output with elapsed-time/status text.
  const output=rendered.includes('\nOutput:\n')?rendered.slice(rendered.indexOf('\nOutput:\n')+'\nOutput:\n'.length).trim():rendered;
  let parsed; try { parsed=JSON.parse(output); } catch { assert.fail(`codemode script output must be structured JSON: ${rendered}`); }
  assert.equal(parsed.ok,true,JSON.stringify(parsed));
  const rs=records(parsed); assert.equal(rs.length,1,'codemode received a JobRecord object');
  await ended(rs[0]);
  assert(h.events.some(e=>e.type==='tool_execution_end'&&e.toolName==='process_start'&&e.parentToolCallId),'real nested execution');
  assert.equal(h.toolResults('process_start').length,0,'nested result is not a forged independent transcript pair');
  assertDelivery(h);
});

test('production: READY event while real server live, then explicit stop', {timeout:20000},async t=>{
  const h=await fixture(t);
  const server=path.join(h.cwd,'server.cjs');
  await writeFile(server,`require('node:http').createServer((q,s)=>s.end('ok')).listen(0,'127.0.0.1',()=>console.log('READY'));`);
  const start=await invoke(h,'process_start',{command:`exec ${q(process.execPath)} ${q(server)}`,patterns:['READY'],wake_on:['pattern','exit']});
  const r=record(start); await h.trackPid(r.pid);
  const ns=await delivered(h,r.id); assert(ns.some(e=>textParts(e).includes('READY')));
  assert(await alive(r.pid),'readiness must not stop server'); assert.equal((await meta(r)).state,'running');
  for(const e of ns) visible(e,r);
  const before=notices(h,r.id).length;
  const stop=await invoke(h,'process_stop',{id:r.id}); const stopped=record(stop); visible(stop,stopped,{end:true});
  assert.equal(stopped.state,'stopped'); assert.equal(stopped.cleanup.status,'complete'); assert(!await alive(r.pid));
  await delay(100); assert.equal(notices(h,r.id).length,before,'intentional stop adds no automatic wake');
  assertDelivery(h);
});

test('production: busy completion is outboxed, inspect is read-only, event after real tool result', {timeout:25000},async t=>{
  const gate=deferred(); let entered=false, inspected;
  t.after(()=>gate.resolve());
  const h=await fixture(t,{customTools:[{name:'fixture_hold',label:'Fixture gate',description:'Offline boundary fixture',parameters:{type:'object',properties:{id:{type:'string'}},required:['id']},
    async execute(_id,args,_signal,_update,ctx) { entered=true; await gate.promise; inspected=await ctx.executeTool('process_inspect',{id:args.id}); return {content:[{type:'text',text:'fixture gate complete'}],details:{}}; }}]});
  const job=await gated(h,'busy');
  const toolId='hold-adjacency'; h.provider.plan({content:[call('fixture_hold',{id:job.r.id},toolId)]});
  const run=h.human('independent foreground tool'); await eventually(()=>entered);
  await job.release(); await ended(job.r); await delay(50);
  assert.equal(notices(h,job.r.id).length,0); assert.equal(h.session.getFollowUpMessages().length,0); assert.equal(h.session.getSteeringMessages().length,0);
  gate.resolve(); await run; const ns=await delivered(h,job.r.id); assert(inspected.result?.structuredContent); assert(!inspected.isError);
  const entries=h.entries();
  const ci=entries.findIndex(e=>e.type==='message'&&e.message.role==='assistant'&&e.message.content.some(c=>c.type==='toolCall'&&c.id===toolId));
  const ri=entries.findIndex(e=>e.type==='message'&&e.message.role==='toolResult'&&e.message.toolCallId===toolId);
  const ni=entries.indexOf(ns[0]); assert(ci>=0&&ri>ci&&ni>ri,'notification appended only after tool result');
  assert(!entries.slice(ci+1,ri).some(e=>e.type==='custom_message'));
  assert(h.provider.requests.some(r=>contains(r.messages,job.r.id)&&contains(r.messages,'succeeded')));
  assertDelivery(h);
});

test('production: queue to Escape holds durable events, foreign/handled input cannot resume, accepted human does', {timeout:30000},async t=>{
  const h=await fixture(t,{extensions:[pi=>pi.on('input',e=>e.text==='handled-human'?{action:'handled'}:undefined)]});
  const a=await gated(h,'escape-a'), b=await gated(h,'escape-b');
  const count=h.provider.requests.length; h.provider.plan({hold:true}); const run=h.human('blocked independent reasoning');
  await eventually(()=>h.provider.requests.length>count);
  await a.release(); await b.release(); await ended(a.r); await ended(b.r);
  h.controls.pi.sendMessage({customType:'foreign-fixture',content:'queued-then-Escape',display:true},{triggerTurn:true,deliverAs:'followUp'});
  await h.escape(); await run;
  assert(!h.customEntries().some(e=>textParts(e).includes('queued-then-Escape')));
  const ids=[a.r.id,b.r.id];
  const absent=()=>ids.every(id=>notices(h,id).length===0);
  assert(absent());
  await h.session.sendCustomMessage({customType:'foreign-fixture',content:'foreign extension wake',display:true},{triggerTurn:true,deliverAs:'followUp'}); await h.idle();
  await h.session.sendUserMessage('extension origin input',{deliverAs:'followUp'}); await h.idle();
  assert(absent(),'foreign extension wakes do not release process hold');
  await h.human('handled-human'); await delay(100); assert(absent(),'handled input is not accepted human resumption');
  // Regression: a consumed interactive input must not leave a stale release
  // token that the next extension-origin accepted user run can spend.
  await h.session.sendUserMessage('extension after consumed human',{deliverAs:'followUp'}); await h.idle();
  assert(absent(),'extension run after handled human cannot spend stale human-release evidence');
  let retainedRows=[];
  await eventually(async()=>{retainedRows=await durableRows(a.r); return ids.every(id=>retainedRows.some(row=>row.event.jobId===id));},{description:'durable outbox rows after abort'});
  const recordedIds=retainedRows.filter(row=>ids.includes(row.event.jobId)).map(row=>row.event.id);
  assert(recordedIds.length>=2,'event rows, not merely job metadata, survive abort');
  const resumeRequests=h.provider.requests.length;
  await h.human('genuine accepted interactive resume');
  for(const id of ids) await delivered(h,id);
  const batchEntries=h.customEntries().filter(e=>ids.some(id=>textParts(e).includes(id)));
  assert.equal(batchEntries.length,1,'two retained terminal events coalesce into one bounded batch');
  assert.equal(h.provider.requests.length,resumeRequests+2,'one human request plus one automatic batch continuation, not a wake chain');
  const idsSeen=noticeIds(batchEntries);
  assert(idsSeen.length>=2&&idsSeen.every(id=>recordedIds.includes(id)),'delivered IDs are original durable event IDs, not semantic acknowledgements');
  assert(h.provider.requests.some(r=>ids.every(id=>contains(r.messages,id))),'both retained events reach actual fake provider');
  assertDelivery(h);
});

test('production: real compaction preserves full ancestry without replaying accepted events', {timeout:30000},async t=>{
  const compactGate=deferred(); let entered=false;
  t.after(()=>compactGate.resolve());
  const h=await fixture(t,{extensions:[pi=>pi.on('session_before_compact',async e=>{entered=true; await compactGate.promise; return {compaction:{summary:'offline summary deliberately omits process events',firstKeptEntryId:e.preparation.firstKeptEntryId,tokensBefore:e.preparation.tokensBefore}};})]});
  const released=await gated(h,'before-compaction');
  await released.release(); const done=released.r; await ended(done); await delivered(h,done.id);
  const before=notices(h,done.id).length, acceptedIds=noticeIds(notices(h,done.id)); assert(acceptedIds.length);
  const pending=await gated(h,'compact'); const anchor=h.sessionManager.getLeafId();
  for(let i=0;i<4;i++) await h.human(`padding ${i} ${'x '.repeat(300)}`);
  const compact=h.session.compact(); await eventually(()=>entered);
  await pending.release(); await ended(pending.r); assert.equal(notices(h,pending.r.id).length,0);
  compactGate.resolve(); await compact;
  assert(h.entries().some(e=>e.id===anchor),'launch ancestry survives compaction in full branch');
  assert(acceptedIds.every(id=>!JSON.stringify(h.sessionManager.buildSessionContext()).includes(id)),'summary actually removed old accepted IDs from projected context');
  await h.human('accepted human after compaction'); await delivered(h,pending.r.id);
  assert.equal(notices(h,done.id).length,before,'accepted event not replayed because summary omitted it');
  assert.deepEqual(noticeIds(notices(h,done.id)),acceptedIds);
  assertDelivery(h);
});

test('production: tree divergence irreversibly retires delivery but inspect and control survive', {timeout:25000},async t=>{
  const h=await fixture(t); await h.human('before launch ancestor'); const ancestor=h.sessionManager.getLeafId();
  const job=await gated(h,'branch',{prefix:'printf READY; ',patterns:['READY'],wake_on:['pattern','exit']});
  await delivered(h,job.r.id);
  const control=await gated(h,'branch-control'); await h.trackPid(control.r.pid);
  const ownerLeaf=h.sessionManager.getLeafId();
  await h.session.navigateTree(ancestor,{summarize:false}); await h.human('divergent branch accepted user');
  assert(!h.entries().some(e=>e.id===ownerLeaf));
  const inspected=record(await invoke(h,'process_inspect',{id:job.r.id})); assert.equal(inspected.state,'running'); assert.equal(inspected.control.available,true);
  const controlled=record(await invoke(h,'process_stop',{id:control.r.id}));
  assert.equal(controlled.state,'stopped'); assert.equal(controlled.cleanup.status,'complete'); assert(!await alive(control.r.pid),'live control still available after tree divergence');
  await job.release(); await ended(job.r); await delay(100); assert.equal(notices(h,job.r.id).length,0);
  await h.session.navigateTree(ownerLeaf,{summarize:false});
  const prior=notices(h,job.r.id).length; await h.human('return does not reactivate delivery'); await delay(100);
  assert.equal(notices(h,job.r.id).length,prior,'retirement irreversible after returning');
  const stopped=record(await invoke(h,'process_stop',{id:job.r.id})); assert(['complete','not_needed'].includes(stopped.cleanup.status),'known naturally clean terminal job needs no new cleanup');
  assertDelivery(h);
});

test('production: leader exits before stubborn redirected child; runtime natural cleanup is real', {timeout:20000},async t=>{
  const h=await fixture(t); const pidFile=path.join(h.cwd,'child.pid'), leaderRelease=path.join(h.cwd,'leader-exit');
  const child=path.join(h.cwd,'stubborn.cjs');
  await writeFile(child,`require('node:fs').writeFileSync(${JSON.stringify(pidFile)},String(process.pid)); process.on('SIGTERM',()=>{}); setInterval(()=>{},1000);`);
  const command=`${q(process.execPath)} ${q(child)} >/dev/null 2>&1 & while [ ! -f ${q(leaderRelease)} ]; do sleep 0.02; done; exit 0`;
  const r=record(await invoke(h,'process_start',{command,wake_on:[]})); await h.trackPid(r.pid);
  await eventually(()=>existsSync(pidFile)); const pid=Number(await readFile(pidFile,'utf8')); await h.trackPid(pid); assert(await alive(pid));
  await writeFile(leaderRelease,'go'); const end=await ended(r);
  assert.equal(end.exitCode,0); assert.equal(end.cleanup.status,'complete'); assert(!await alive(pid),'natural leader exit must kill TERM-ignoring redirected descendant');
});

test('production: actual reload stops stubborn descendants and retains read-only metadata/logs', {timeout:25000},async t=>{
  const h=await fixture(t); const child=path.join(h.cwd,'reload-child.cjs'), pidFile=path.join(h.cwd,'reload.pid');
  await writeFile(child,`require('node:fs').writeFileSync(${JSON.stringify(pidFile)},String(process.pid)); process.on('SIGTERM',()=>{}); setInterval(()=>{},1000);`);
  const r=record(await invoke(h,'process_start',{command:`${q(process.execPath)} ${q(child)} >/dev/null 2>&1 & echo retained-marker; wait`,wake_on:[]}));
  await h.trackPid(r.pid); await eventually(()=>existsSync(pidFile)); const pid=Number(await readFile(pidFile,'utf8')); await h.trackPid(pid);
  const oldCtx=h.controls.ctx; await h.reload();
  assert(h.events.some(e=>e.type==='session_shutdown'&&e.reason==='reload'));
  assert(h.events.some(e=>e.type==='session_start'&&e.reason==='reload'));
  assert.throws(()=>oldCtx.sessionManager,/stale/);
  assert(!await alive(pid)); assert(!await alive(r.pid));
  const historical=record(await invoke(h,'process_inspect',{id:r.id}));
  assert.equal(historical.control.available,false); assert.equal(historical.cleanup.status,'complete');
  assert((await readFile(r.logs.stdout,'utf8')).includes('retained-marker')); await readFile(r.logs.stderr); await meta(r);
  assert.equal(notices(h,r.id).length,0,'old-runtime events do not replay after reload');
  assertDelivery(h);
});

test('production: >2MiB byte-exact capture on both streams and bounded inspect preview', {timeout:25000},async t=>{
  const h=await fixture(t); const script=path.join(h.cwd,'bytes.cjs');
  const expected=Buffer.alloc(2*1024*1024+65537);
  for(let i=0;i<expected.length;i++) expected[i]=i%256;
  Buffer.from('READY\n').copy(expected,0); Buffer.from('\nTAIL-✓\n').copy(expected,expected.length-10);
  const fixtureBytes=path.join(h.cwd,'expected.bin'); await writeFile(fixtureBytes,expected);
  await writeFile(script,`const fs=require('node:fs'),b=fs.readFileSync(${JSON.stringify(fixtureBytes)}); for(let i=0;i<b.length;i+=4096) { const x=b.subarray(i,i+4096); for(const fd of [1,2]) { let n=0; while(n<x.length) n+=fs.writeSync(fd,x,n,x.length-n); } }`);
  const r=record(await invoke(h,'process_start',{command:`exec ${q(process.execPath)} ${q(script)}`,wake_on:[]}));
  const end=await ended(r); assert.equal(end.state,'succeeded'); assert.equal(end.capture.status,'complete');
  for(const stream of ['stdout','stderr']) assert.deepEqual(await readFile(r.logs[stream]),expected,`${stream} bytes from zero through final marker`);
  const preview=await invoke(h,'process_inspect',{id:r.id,tail_lines:200,stream:'both'}); visible(preview,record(preview),{end:true});
  const p=preview.structuredContent.preview??preview.structuredContent.job?.preview;
  const previewBytes=Buffer.byteLength((p?.stdout??'')+(p?.stderr??''));
  assert(p,'explicit inspect preview'); assert(previewBytes<=16384,`preview global 16KiB bound; got ${previewBytes} bytes (stdout=${Buffer.byteLength(p.stdout??'')}, stderr=${Buffer.byteLength(p.stderr??'')})`);
});

test('production: awaited shutdown stops live job before SDK dispose and fallback', {timeout:20000},async t=>{
  const h=await fixture(t);
  const job=await gated(h,'quit',{wake_on:[],prefix:'echo quit-retained; '}); await h.trackPid(job.r.pid);
  await h.session.extensionRunner.emit({type:'session_shutdown',reason:'quit'});
  // These assertions happen BEFORE dispose/fallback, so fallback cannot make
  // a broken lifecycle implementation pass the shutdown acceptance check.
  assert(!await alive(job.r.pid),'graceful shutdown killed actual runtime leader');
  const end=await meta(job.r); assert.equal(end.cleanup.status,'complete'); assert(terminal(end));
  assert((await readFile(job.r.logs.stdout,'utf8')).includes('quit-retained'));
  const n=h.provider.requests.length; await delay(100); assert.equal(h.provider.requests.length,n,'shutdown cannot wake model');
});

test('production: quiet job with empty outbox remains retired after divergence then return before first event', {timeout:25000},async t=>{
  const h=await fixture(t); await h.human('quiet-job prelaunch ancestor'); const ancestor=h.sessionManager.getLeafId();
  const job=await gated(h,'quiet-retirement'); await h.trackPid(job.r.pid);
  const ownerLeaf=h.sessionManager.getLeafId();
  assert.equal(notices(h,job.r.id).length,0);
  assert(!(await durableRows(job.r)).some(row=>row.event.jobId===job.r.id),'critical precondition: no event exists yet to retire');
  await h.session.navigateTree(ancestor,{summarize:false}); await h.human('quiet job is on divergent branch');
  assert(!h.entries().some(e=>e.id===ownerLeaf)); assert(await alive(job.r.pid));
  await h.session.navigateTree(ownerLeaf,{summarize:false}); await h.human('return before first quiet job event');
  assert(h.entries().some(e=>e.id===ownerLeaf));
  assert(!(await durableRows(job.r)).some(row=>row.event.jobId===job.r.id),'still no event before returning');
  const n=h.provider.requests.length; await job.release(); await ended(job.r); await delay(150); await h.idle();
  assert.equal(h.provider.requests.length,n,'first event after return must not automatically wake');
  assert.equal(notices(h,job.r.id).length,0,'job-level retirement persists even when outbox was empty at divergence');
  const historicalResult=await invoke(h,'process_inspect',{id:job.r.id});
  assert.equal(record(historicalResult).state,'succeeded'); visible(historicalResult,record(historicalResult),{end:true});
  assert.equal(notices(h,job.r.id).length,0,'later real user inspection also cannot revive retired delivery');
  assertDelivery(h);
});
