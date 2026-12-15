import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdir, writeFile, readFile, truncate, rm } from 'node:fs/promises';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { createHostFixture, call, eventually, textParts } from './fixture.mjs';

const type = 'pi-processes-notify';
const notices = h => h.customEntries().filter(e => e.customType === type);
const noticesFor = (h, id) => notices(h).filter(e => textParts(e).includes(id));
const idsIn = h => notices(h).flatMap(e => e.details.eventIds);
const q = s => `'${s.replaceAll("'", "'\\''")}'`;
let seq = 0;
async function fixture(t, options) {
  const h = await createHostFixture(options);
  t.after(() => h.dispose());
  return h;
}
function issue(h, name, input, after) {
  const id = `new-contract-${++seq}`;
  h.provider.plan({content:[call(name,input,id)]});
  if (after) h.provider.plan(after);
  const run = h.human(`model issues ${id}`);
  const result = () => h.toolResults(name).find(m => m.toolCallId === id);
  return {run,result};
}
async function invoke(h,name,input) {
  const {run,result} = issue(h,name,input);
  await run;
  const m = result();
  assert(m && !m.isError, textParts(m ?? {}));
  return m;
}
function gateCommand(file, then='exit 0') {
  return `while [ ! -f ${q(file)} ]; do sleep 0.02; done; ${then}`;
}
async function gated(h,label,then,extra={}) {
  const file=path.join(h.cwd,label);
  const {details:{job}} = await invoke(h,'process_start',{command:gateCommand(file,then),...extra});
  return {job,release:()=>writeFile(file,'go'),file};
}
async function terminal(job) {
  await eventually(async()=>JSON.parse(await readFile(path.join(job.jobDir,'meta.json'),'utf8')).endedAt !== null);
}
async function settle(h) { await h.idle(); await delay(350); await h.idle(); }

test('SDK: notifications show only failure stderr unless launch opts out', {timeout:20000}, async t=>{
  const h=await fixture(t);
  for (const [label,exit,options] of [['success',0,{}],['failure',7,{}],['quiet',7,{tail_lines:0}]]) {
    const job=await gated(h,label,`echo READY-private; echo from-stderr >&2; exit ${exit}`,{patterns:['READY'],...options});
    await job.release(); await terminal(job.job);
    await eventually(()=>noticesFor(h,job.job.id).length>0);
    await settle(h);
    const message=noticesFor(h,job.job.id).map(textParts).join(' ');
    assert.match(message,/READY/);
    assert.doesNotMatch(message,/private/);
    assert.equal(message.includes('from-stderr'),label==='failure');
    const wait=await invoke(h,'process_wait',{ids:[job.job.id]});
    assert.equal(textParts(wait).includes('from-stderr'),label==='failure');
    assert.doesNotMatch(JSON.stringify(wait.details.events),/READY-private/);
  }
});

for (const kind of ['extension','sdk']) test(`SDK: allow an active Bash registered by ${kind}`, async t=>{
  const bash={name:'bash',label:'mock',description:'mock',parameters:{type:'object',properties:{}},execute:async()=>({content:[],details:{}})};
  const h=await fixture(t,kind==='sdk'?{customTools:[bash]}:{extensions:[pi=>pi.registerTool(bash)]});
  assert(h.controls.pi.getActiveTools().includes('bash'));
  assert.notEqual(h.controls.pi.getAllTools().find(tool=>tool.name==='bash').sourceInfo.source,'builtin');
  const result=await invoke(h,'process_start',{command:'printf runner-ok',wait_ms:2500,tail_lines:1,wake_on:[]});
  assert.equal(result.details.job.exitCode,0);
  assert.equal(result.details.previews[result.details.job.id].stdout.trim(),'runner-ok');
});

test('SDK: block launch when Bash is disabled', async t=>{
  const h=await fixture(t,{settings:{defaultTools:[]}});
  for(let i=0;i<2;i++){
    const attempt=issue(h,'process_start',{command:'touch unexpected'});
    await attempt.run;
    assert.equal(attempt.result().details.error.code,'bash_unavailable');
    assert.match(textParts(attempt.result()),/No command was started/);
  }
  await assert.rejects(readFile(path.join(h.cwd,'unexpected')),{code:'ENOENT'});
});

test('SDK: disabling Bash preserves control of existing jobs', async t=>{
  const h=await fixture(t);
  const a=await gated(h,'running');
  h.controls.pi.setActiveTools(h.controls.pi.getActiveTools().filter(name=>name!=='bash'));
  const attempt=issue(h,'process_start',{command:'true'});
  await attempt.run;
  assert.equal(attempt.result().details.error.code,'bash_unavailable');
  const stop=await invoke(h,'process_stop',{id:a.job.id});
  assert.equal(stop.details.job.cleanupStatus,'complete');
});

test('SDK: shared storage pressure pauses logs, not matching; recovery never requests a turn', {timeout:30000}, async t=>{
  const root=process.env.PI_CODING_AGENT_DIR;
  const config=path.join(root,'processes-local.json');
  const other=path.join(root,'process-jobs','sibling-session','runtime','live');
  const load=path.join(other,'stdout.log');
  await writeFile(config,JSON.stringify({maxStorageBytes:32*1024*1024}));
  t.after(async()=>{ await rm(config,{force:true}); await rm(other,{recursive:true,force:true}); });
  const h=await fixture(t);
  const marker=path.join(h.cwd,'emit-match'),finish=path.join(h.cwd,'finish');
  const start=await invoke(h,'process_start',{
    command:`echo before; while [ ! -f ${q(marker)} ]; do echo tick; sleep .1; done; echo MATCH; while [ ! -f ${q(finish)} ]; do echo lost >&2; sleep .1; done; echo after`,
    patterns:['MATCH'],wake_on:[],deadline_ms:22000
  });
  const {id,stdoutPath,stderrPath}=start.details.job;
  const storage=()=>h.sends.filter(s=>s.message.customType==='pi-processes-storage');
  const calls=h.provider.requests.length;
  await mkdir(other,{recursive:true});
  await writeFile(load,'');
  await truncate(load,64*1024*1024);
  await eventually(()=>storage().length===1,{timeoutMs:8000,description:'storage pause'});
  assert.match(storage()[0].message.content,/paused.*budget.*discarded.*Free disk/);
  assert.equal(h.provider.requests.length,calls);
  await writeFile(marker,'go');
  const match=await invoke(h,'process_wait',{ids:[id],wait_ms:2500});
  assert.equal(match.details.wait.outcome,'pattern');
  assert.equal(match.details.jobs[0].state,'running');
  assert.match(match.details.jobs[0].logPause,/budget/);
  await delay(350);
  assert.equal(storage().length,1);
  const during=await invoke(h,'process_inspect',{id,tail_lines:2});
  assert.match(textParts(during),/LOG GAP.*paused/);
  const beforeResume=h.provider.requests.length;
  await rm(load);
  await eventually(()=>storage().length===2,{timeoutMs:8000,description:'storage recovery'});
  assert.match(storage()[1].message.content,/resumed.*incomplete/);
  assert.equal(h.provider.requests.length,beforeResume);
  await writeFile(finish,'go');
  const ended=await invoke(h,'process_wait',{ids:[id],until:'terminal',wait_ms:3000});
  assert.equal(ended.details.jobs[0].state,'succeeded');
  assert.equal(ended.details.jobs[0].captureStatus,'incomplete');
  assert.match(textParts(ended),/LOG GAP/);
  const result=await invoke(h,'process_inspect',{id,tail_lines:5});
  assert.match(textParts(result),/LOG GAP/);
  assert.equal(result.details.job.logPause,undefined);
  assert(result.details.job.logBytesLost>0);
  assert.match(await readFile(stdoutPath,'utf8'),/^before[\s\S]*after/);
  assert.doesNotMatch(await readFile(stdoutPath,'utf8'),/MATCH/);
  assert.equal(storage().length,2);
  assert(storage().every(s=>s.options.triggerTurn===false));
  assert.equal(notices(h).length,0);
  assert(!(await readFile(stderrPath,'utf8')).includes('MATCH'));
});

test('SDK: unwatch from codemode keeps process alive, mutes pending and future events', {timeout:20000}, async t=>{
  const h=await fixture(t,{codemode:true}); const a=await gated(h,'mute-running'); const b=await gated(h,'mute-ended');
  const hold=h.provider.plan({hold:true,content:[call('codemode',{code:`text(await tools.process_unwatch({ids:${JSON.stringify([a.job.id,b.job.id])}}))`},'mute-both')]});
  const run=h.human('mute both'); await eventually(()=>!h.session.isIdle); await b.release(); await terminal(b.job); hold.resolve(); await run;
  const outer=h.toolResults('codemode').find(r=>r.toolCallId==='mute-both'); assert.match(textParts(outer),/"operation":"unwatch"/);
  const muted=await invoke(h,'process_unwatch',{ids:[a.job.id,b.job.id]});
  assert(textParts(muted).includes(a.job.id+': automatic notifications off; process continues running'));
  assert(textParts(muted).includes(b.job.id+': automatic notifications off; process already ended (succeeded)'));
  assert(!textParts(muted).includes('stdout='));
  const timeout=await invoke(h,'process_wait',{ids:[a.job.id],wait_ms:20}); assert.match(textParts(timeout),/still running; automatic notifications off/);
  await a.release(); await terminal(a.job); await settle(h); assert.equal(notices(h).length,0);
  for(const id of [a.job.id,b.job.id]) {const result=await invoke(h,'process_inspect',{id}); assert.equal(result.details.job.state,'succeeded');assert(result.details.events.some(e=>e.kind==='terminal'));}
});
test('SDK: bounded Ready, exit before/with Ready, timeout and wait auto-tail', {timeout:20000}, async t => {
  const h=await fixture(t);
  const ready=await invoke(h,'process_start',{command:'echo READY; sleep 15',patterns:['READY'],wait_ms:1500});
  assert.equal(ready.details.wait.outcome,'pattern');
  assert.equal(ready.details.job.state,'running');
  const pattern=ready.details.events.find(e=>e.kind==='pattern');
  assert(pattern); assert(textParts(ready).includes(pattern.id));
  assert.deepEqual(ready.details.observedEventIds,[pattern.id]);
  const waiting=await invoke(h,'process_wait',{ids:[ready.details.job.id],after_event_id:pattern.id,wait_ms:45});
  assert.equal(waiting.details.wait.outcome,'timeout');
  assert.equal(waiting.details.jobs[0].state,'running');
  assert.equal(waiting.details.previews,undefined);
  assert(!textParts(waiting).includes(`event=${pattern.id}`));
  await invoke(h,'process_stop',{id:ready.details.job.id});
  const early=await invoke(h,'process_start',{command:'true',patterns:['READY'],wait_ms:1500,wake_on:['pattern','failure']});
  assert.equal(early.details.wait.outcome,'terminal');
  assert.match(textParts(early),/no pattern matched/);
  const both=await invoke(h,'process_start',{command:'echo READY',patterns:['READY'],wait_ms:1500});
  assert.equal(both.details.wait.outcome,'terminal');
  assert.deepEqual(both.details.events.map(e=>e.kind),['pattern','terminal']);
  const a=await gated(h,'stderr-dump',"head -c 10000 /dev/zero | tr '\\0' E >&2; exit 7",{wake_on:[]});
  const b=await gated(h,'stdout-dump','echo stdout-fallback; exit 8',{wake_on:[]});
  const long=issue(h,'process_wait',{ids:[a.job.id,b.job.id],mode:'all',until:'terminal',wait_ms:2500});
  await eventually(()=>h.events.some(e=>e.type==='tool_call'&&e.toolName==='process_wait'&&e.input?.ids?.includes(a.job.id)),{timeoutMs:2500,description:'parallel terminal wait'});
  await a.release(); await b.release(); await long.run;
  const result=long.result(); assert.equal(result.details.wait.outcome,'terminal');
  assert.deepEqual(result.details.wait.satisfiedIds,[a.job.id,b.job.id]);
  assert(result.details.previews[a.job.id].stderr.includes('EEE'));
  assert.equal(result.details.previews[b.job.id],undefined);
  assert.doesNotMatch(textParts(result),/stdout-fallback/);
  const explicit=await invoke(h,'process_wait',{ids:[b.job.id],tail_lines:2});
  assert.match(explicit.details.previews[b.job.id].stdout,/stdout-fallback/);
  assert(Object.values(result.details.previews).reduce((n,p)=>n+Buffer.byteLength(p.stdout)+Buffer.byteLength(p.stderr),0)<=4096);
  const zero=await invoke(h,'process_wait',{ids:[a.job.id],tail_lines:0,wait_ms:1});
  assert.equal(zero.details.previews,undefined);
  await settle(h); assert.equal(notices(h).length,0);
});

test('SDK: A notification run inspects terminal B; persisted successful result prevents duplicate, including after new input', {timeout:20000},async t=>{
  const h=await fixture(t);
  const b=await gated(h,'inspect-b');
  const a=await gated(h,'wake-a');
  const hold=h.provider.plan({hold:true,content:[call('process_inspect',{id:b.job.id},'direct-in-a')]});
  await a.release(); await eventually(()=>noticesFor(h,a.job.id).length===1);
  await b.release(); await terminal(b.job); hold.resolve();
  await eventually(()=>h.toolResults('process_inspect').some(r=>r.toolCallId==='direct-in-a'));
  await settle(h);
  const direct=h.toolResults('process_inspect').find(r=>r.toolCallId==='direct-in-a');
  const [event]=direct.details.events;
  assert.equal(event.kind,'terminal'); assert.equal(direct.details.receiptSchema,2);
  assert(h.provider.requests.some(r=>r.messages.some(m=>m.role==='toolResult'&&m.toolCallId==='direct-in-a'&&textParts(m).includes(event.id))));
  assert.equal(noticesFor(h,b.job.id).length,0);
  await h.human('next human turn does not replay B'); await settle(h);
  assert.equal(noticesFor(h,b.job.id).length,0);
  const inspected=await invoke(h,'process_inspect',{id:b.job.id});
  assert.equal(inspected.details.events[0].id,event.id);
  assert.equal(inspected.details.events[0].evidence.postEntryAssistantCompleted,true);
  assert.match(textParts(inspected),/wake=suppressed/);
});

test('SDK: sequential and parallel direct outcomes settle without another turn', {timeout:20000}, async t=>{
  const h=await fixture(t);
  for (let i=0;i<3;i++) {
    const result=await invoke(h,'process_start',{command:'exit 0',wait_ms:3000});
    assert.equal(result.details.job.state,'succeeded');
    assert(result.details.observedEventIds.includes(result.details.job.id+':evt:1'));
  }
  const a=await gated(h,'parallel-a','exit 1');
  const b=await gated(h,'parallel-b');
  const hold=h.provider.plan({hold:true,content:[
    call('process_inspect',{id:a.job.id},'parallel-a'),
    call('process_inspect',{id:b.job.id},'parallel-b')
  ]});
  const run=h.human('inspect both');
  await eventually(()=>!h.session.isIdle);
  await Promise.all([a.release(),b.release()]);
  await Promise.all([terminal(a.job),terminal(b.job)]);
  hold.resolve();
  await run;
  await settle(h);
  for(const item of [a,b]) {
    const result=h.toolResults('process_inspect').find(m=>m.details?.job?.id===item.job.id);
    assert(result?.details?.observedEventIds?.includes(item.job.id+':evt:1'));
    assert.equal(noticesFor(h,item.job.id).length,0);
  }
});

// A single outer result covers two sequential nested inspections. The preview
// object itself contains a truncation flag, independent of SDK output limits.
for (const fail of [false,true]) test(`SDK: paired previews in codemode (${fail?'error':'success'})`, {timeout:20000}, async t=>{
  const h=await fixture(t,{codemode:true});
  const jobs=[
    await gated(h,'pair-failed','echo failed >&2; exit 1'),
    await gated(h,'pair-ok','echo passed')
  ];
  const ids=jobs.map(j=>j.job.id);
  const code=`for(let id of ${JSON.stringify(ids)}) {
    let r=await tools.process_inspect({id,tail_lines:22});
    text([r.job.state,r.preview]);
  }${fail?"throw new Error('incomplete outer call')":""}`;
  const hold=h.provider.plan({hold:true,content:[call('codemode',{code},'pair')]});
  const run=h.human('check both previews');
  await eventually(()=>!h.session.isIdle);
  await Promise.all(jobs.map(j=>j.release()));
  await Promise.all(jobs.map(j=>terminal(j.job)));
  assert.equal(notices(h).length,0);
  hold.resolve();
  await run;
  await settle(h);
  const outer=h.toolResults('codemode').find(r=>r.toolCallId==='pair');
  const body=textParts(outer);
  assert.equal((body.match(/"truncated":false/g)??[]).length,2);
  assert.match(body,/"failed"/);
  assert.match(body,/"succeeded"/);
  const expected=ids.map(id=>id+':evt:1');
  assert.deepEqual(idsIn(h).sort(),fail?[...expected].sort():[]);
  assert.equal(notices(h).length,fail?1:0);
  if (fail) assert.equal(outer.details?.processReceipt,undefined);
  else {
    assert.deepEqual(outer.details.processReceipt.observedEventIds,expected);
    for(const id of expected) assert(body.includes('event='+id+' '));
  }
  await h.human('continue');
  await settle(h);
  assert.deepEqual(idsIn(h).sort(),fail?[...expected].sort():[]);
});

for (const mode of ['success','literal','exception','truncated','spill','rewind']) test(`SDK: nested terminal receipt ${mode}`, {timeout:20000}, async t=>{
  const h=await fixture(t,{codemode:true});
  const b=await gated(h,'hidden-b');
  const a=await gated(h,'wake-a');
  const rewind=h.sessionManager.getLeafId();
  const suffix=mode==='exception'?"throw new Error('test failure')":(mode==='truncated'||mode==='spill')?"text('x'.repeat(90000))":mode==='literal'?"text({truncated:false})":"text('hidden')";
  const hold=h.provider.plan({hold:true,content:[call('process_inspect',{},'list-in-a'),call('codemode',{code:`${mode==='spill'?'// @options: {"max_output_tokens": 512}\n':''}await tools.process_inspect({id:${JSON.stringify(b.job.id)}}); ${suffix};`},'nested-hidden')]});
  await a.release(); await eventually(()=>noticesFor(h,a.job.id).length===1);
  await b.release(); await terminal(b.job);
  assert.equal(noticesFor(h,b.job.id).length,0,'no steering');
  hold.resolve();
  await eventually(()=>h.toolResults('codemode').some(r=>r.toolCallId==='nested-hidden'));
  await settle(h);
  const [list]=h.toolResults('process_inspect');
  assert.equal(h.toolResults('process_inspect').length,1, 'only the direct list has an outer tool result');
  assert(list.details.jobs.some(job=>job.id===b.job.id && job.state==='succeeded'));
  assert.equal(list.details.observedEventIds,undefined);
  assert(h.events.some(e=>e.type==='tool_execution_end'&&e.toolName==='process_inspect'&&e.parentToolCallId));
  const outer=h.toolResults('codemode').find(r=>r.toolCallId==='nested-hidden');
  if(mode==='spill') {
    assert(outer.details?.fullOutputPath);
    assert(textParts(outer).length<16384,'spill must fit below the receipt size limit');
  }
  const accepted=mode==='literal'||mode==='success'||mode==='rewind';
  assert.equal(noticesFor(h,b.job.id).length,accepted?0:1);
  assert.equal(!!outer.details?.processReceipt,accepted,textParts(outer).slice(-600));
  if(accepted) assert(h.provider.requests.some(r=>r.messages.some(m=>m.toolCallId==='nested-hidden' && textParts(m).includes('Process outcomes:'))));
  if(mode==='rewind') { await h.session.navigateTree(rewind,{summarize:false}); assert(!h.sessionManager.getBranch().some(e=>e.message?.toolCallId==='nested-hidden')); }
});

for (const boundary of ['completed','aborted','error','no-progress']) {
  test(`SDK: actual >8 KiB independent spill with ${boundary} boundary`,{timeout:25000},async t=>{
    // Long real private log paths make 12 terminal lines span at least three production-size batches.
    const previous=process.env.PI_CODING_AGENT_DIR;
    const long=path.join(previous,...Array.from({length:6},(_,i)=>`${i}${'a'.repeat(174)}`));
    await mkdir(long,{recursive:true});
    let h;
    process.env.PI_CODING_AGENT_DIR=long;
    try { h=await fixture(t,{label:`spill-${boundary}`}); }
    finally { process.env.PI_CODING_AGENT_DIR=previous; }
    const file=path.join(h.cwd,'all');
    const calls=Array.from({length:12},(_,i)=>call('process_start',{command:gateCommand(file),label:`spill-${i}`},`spill-${i}`));
    h.provider.plan({content:calls});
    await h.human('launch 12 independent jobs');
    const jobs=h.toolResults('process_start').map(r=>r.details.job);
    assert.equal(jobs.length,12);
    if(boundary==='no-progress') {
      const original=h.session.sendCustomMessage;
      h.session.sendCustomMessage=(message,options)=>message.customType===type
        ? original({customType:'fixture-not-persisted-as-notify',content:'different provenance',display:false},options)
        : original(message,options);
    }
    const first=h.provider.plan({hold:boundary==='aborted',stopReason:boundary==='error'?'error':undefined});
    const before=h.provider.requests.length;
    await writeFile(file,'go');
    await Promise.all(jobs.map(terminal));
    await eventually(()=>h.provider.requests.length>before);
    if(first) await h.escape();
    if(boundary==='completed') {
      await eventually(()=>idsIn(h).length===jobs.length,{description:'all independent spill batches'});
      await settle(h);
      assert(notices(h).length>=3);
      assert.equal(new Set(idsIn(h)).size,jobs.length);
      assert(notices(h).every(e=>Buffer.byteLength(textParts(e))<=8192));
    } else {
      await settle(h);
      assert.equal(h.provider.requests.length,before+1);
      assert.equal(notices(h).length,boundary==='no-progress'?0:1);
      if(boundary!=='no-progress') {
        const delivered=new Set(idsIn(h));
        await h.human('resume the undispatched spill');
        await eventually(()=>idsIn(h).length===jobs.length);
        await settle(h);
        assert.equal(new Set(idsIn(h)).size,jobs.length);
        assert([...delivered].every(id=>idsIn(h).filter(other=>id===other).length===1));
      }
    }
  });
}

for (const compact of [false,true]) {
  test(`SDK: terminal receipt followed by provider error (${compact?'discarded by compaction':'retained'})`,{timeout:20000},async t=>{
    const h=await fixture(t,{extensions:[pi=>pi.on('session_before_compact',e=>({compaction:{summary:'Process result deliberately omitted',firstKeptEntryId:e.preparation.firstKeptEntryId,tokensBefore:e.preparation.tokensBefore}}))]});
    const b=await gated(h,'provider-error');
    const started=h.provider.plan({hold:true,content:[call('process_inspect',{id:b.job.id},'inspect-then-error')]});
    h.provider.plan({stopReason:'error'});
    const run=h.human('direct result followed by offline provider error');
    await eventually(()=>h.provider.gates.has(started) && !h.session.isIdle);
    await b.release(); await terminal(b.job); started.resolve(); await run;
    await settle(h);
    const receipt=h.toolResults('process_inspect').find(r=>r.toolCallId==='inspect-then-error');
    const event=receipt.details.events[0];
    assert.equal(noticesFor(h,b.job.id).length,0);
    const count=h.provider.requests.length;
    if(compact) {
      // Keep a later nonhuman message, not the failed/missing assistant response.
      await h.session.sendCustomMessage({customType:'padding',content:'x '.repeat(1000),display:false},{triggerTurn:false});
      await h.session.compact();
      assert(!JSON.stringify(h.sessionManager.buildSessionContext()).includes(event.id));
      assert(h.entries().some(e=>e.id===event.owner.anchorEntryId));
      await settle(h);
      assert.equal(h.provider.requests.length,count,'compaction alone must not retry');
    }
    await h.human('resume after provider error'); await settle(h);
    assert.equal(noticesFor(h,b.job.id).length,compact?1:0);
    if(compact) assert(idsIn(h).includes(event.id));
  });
}

test('SDK: wake_on distinguishes clean exit before Ready from failure, deadline from wait', {timeout:20000}, async t => {
  const h=await fixture(t);
  const quiet=await gated(h,'quiet-early','exit 0',{patterns:['READY'],wake_on:['pattern','failure']});
  await quiet.release(); await terminal(quiet.job); await settle(h);
  assert.equal(noticesFor(h,quiet.job.id).length,0);
  const defaulted=await gated(h,'default-early','exit 0',{patterns:['READY']});
  await defaulted.release(); await terminal(defaulted.job);
  await eventually(()=>noticesFor(h,defaulted.job.id).length===1);
  await settle(h);
  const bounded=await invoke(h,'process_start',{command:'sleep 10',deadline_ms:75,wait_ms:1500,wake_on:['exit','failure']});
  assert.equal(bounded.details.wait.outcome,'terminal');
  assert.equal(bounded.details.job.state,'timed_out');
  assert.deepEqual(bounded.details.job.wakeOn,['exit']);
  assert.equal(noticesFor(h,bounded.details.job.id).length,0);
});

test('SDK: Escape aborts a running wait without killing its accepted process', {timeout:20000}, async t => {
  const h=await fixture(t);
  const gatedJob=await gated(h,'abort-wait');
  const waiting=issue(h,'process_wait',{ids:[gatedJob.job.id],until:'terminal',wait_ms:10000});
  await eventually(()=>h.events.some(e=>e.type==='tool_call'&&e.toolName==='process_wait'));
  await h.escape(); await waiting.run;
  const result=waiting.result();
  assert.equal(result?.details?.wait?.outcome,'aborted');
  assert.equal(result.details.jobs[0].state,'running');
  await gatedJob.release(); await terminal(gatedJob.job); await settle(h);
  assert.equal(noticesFor(h,gatedJob.job.id).length,0);
  await h.human('resume after Escape');
  await eventually(()=>noticesFor(h,gatedJob.job.id).length===1);
});

test('SDK: rewind before an unconfirmed codemode receipt restores the terminal wake', {timeout:20000},async t=>{
  const h=await fixture(t,{codemode:true}); const b=await gated(h,'nested-rewind'); const before=h.sessionManager.getLeafId();
  const hold=h.provider.plan({hold:true,content:[call('codemode',{code:`await tools.process_inspect({id:${JSON.stringify(b.job.id)}}); text('done')`},'rewind-outer')]});
  h.provider.plan({stopReason:'error'}); const run=h.human('inspect then provider failure'); await eventually(()=>!h.session.isIdle);
  await b.release(); await terminal(b.job); hold.resolve(); await run;
  const id=h.toolResults('codemode').find(r=>r.toolCallId==='rewind-outer').details.processReceipt.observedEventIds[0];
  assert.equal(noticesFor(h,b.job.id).length,0); await h.session.navigateTree(before,{summarize:false});
  await h.human('continue from before receipt'); await eventually(()=>idsIn(h).includes(id)); await settle(h);assert.equal(idsIn(h).filter(e=>e===id).length,1);
});
test('SDK: rewind after an unconfirmed direct receipt restores eligibility with launch ancestry intact', {timeout:20000}, async t => {
  const h=await fixture(t);
  const bg=await gated(h,'rewind-direct');
  const rewindPoint=h.sessionManager.getLeafId();
  const gate=h.provider.plan({hold:true,content:[call('process_inspect',{id:bg.job.id},'rewind-inspect')]});
  h.provider.plan({stopReason:'error'});
  const run=h.human('unconfirmed inspect before rewind');
  await eventually(()=>!h.session.isIdle);
  await bg.release(); await terminal(bg.job); gate.resolve(); await run;
  const event=h.toolResults('process_inspect').find(r=>r.toolCallId==='rewind-inspect').details.events[0];
  assert.equal(noticesFor(h,bg.job.id).length,0);
  await h.session.navigateTree(rewindPoint,{summarize:false});
  assert(h.entries().some(e=>e.id===event.owner.anchorEntryId));
  assert.equal(h.toolResults('process_inspect').length,0);
  await h.human('valid user turn after rewind');
  await eventually(()=>idsIn(h).includes(event.id));
  await settle(h);
  assert.equal(idsIn(h).filter(id=>id===event.id).length,1);
});

test('SDK: a persisted result with stripped model text is not a trusted receipt', {timeout:20000}, async t => {
  const h=await fixture(t,{extensions:[pi=>pi.on('tool_result',e=>e.toolName==='process_inspect' ? {
    content:[{type:'text',text:'fixture stripped the actual process fields'}],details:e.details,
  } : undefined)]});
  const bg=await gated(h,'edited-result');
  const gate=h.provider.plan({hold:true,content:[call('process_inspect',{id:bg.job.id},'inspect-redacted')]});
  const run=h.human('tool result will be edited before persistence');
  await eventually(()=>!h.session.isIdle);
  await bg.release(); await terminal(bg.job); gate.resolve(); await run;
  const receipt=h.toolResults('process_inspect').find(r=>r.toolCallId==='inspect-redacted');
  assert(receipt.details.observedEventIds.length>0,'fixture preserved receipt metadata');
  assert.match(textParts(receipt),/stripped/);
  await eventually(()=>noticesFor(h,bg.job.id).length===1);
  assert(idsIn(h).includes(receipt.details.observedEventIds[0]));
});
