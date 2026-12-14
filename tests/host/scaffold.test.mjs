import test from 'node:test';
import assert from 'node:assert/strict';
import { createHostFixture, call, deferred, eventually, contains, textParts, assertIsolation } from './fixture.mjs';

// These exercise fixture plumbing only. Production integration is a separate acceptance task.
test('scaffold: isolated real AgentSession can request fixture tool and observe provider context',async t=>{
  assertIsolation();
  const host=await createHostFixture({loadProduction:false,customTools:[{
    name:'fixture_data',label:'Fixture data',description:'Offline fixture only',parameters:{type:'object',properties:{}},
    outputSchema:{type:'object',properties:{answer:{type:'number'}},required:['answer']},
    async execute(){return {content:[{type:'text',text:'fixture answer=42'}],details:{answer:42},structuredContent:{answer:42}};},
  }]});
  t.after(()=>host.dispose());
  host.provider.plan({content:[call('fixture_data',{})]});
  await host.human('exercise fixture tool'); await host.idle();
  assert.equal(host.toolResults('fixture_data').length,1);
  assert.equal(host.events.find(e=>e.type==='tool_execution_end'&&e.toolName==='fixture_data').result.structuredContent.answer,42);
  assert(host.provider.requests.some(r=>contains(r.messages,'fixture answer=42')));
  assert(host.contexts.length>=2);
  assert(host.provider.requests.every(r=>r.system===host.initialSystemPrompt));
  assert.equal(host.events.find(e=>e.type==='input').source,'interactive');
  assert(host.events.some(e=>e.type==='agent_settled'&&e.idle));
});

test('scaffold: blocked provider supports deterministic queue-clear plus abort',async t=>{
  const host=await createHostFixture({loadProduction:false}); t.after(()=>host.dispose());
  host.provider.plan({hold:true});
  const run=host.session.prompt('fixture blocked request');
  await eventually(()=>host.provider.requests.length===1,{description:'blocked provider entry'});
  host.controls.pi.sendMessage({customType:'scaffold-only',content:'fixture-lost-custom',display:true},{triggerTurn:true,deliverAs:'followUp'});
  const restored=await host.escape(); await run;
  assert.deepEqual(restored,{steering:[],followUp:[]});
  assert(!host.customEntries().some(e=>e.content==='fixture-lost-custom'));
  assert(!host.provider.requests.some(r=>contains(r.messages,'fixture-lost-custom')));
  assert(host.events.some(e=>e.type==='agent_settled'&&e.aborted));
});

test('scaffold: actual built-in codemode receives structured nested tool result',async t=>{
  const host=await createHostFixture({loadProduction:false,codemode:true,customTools:[{
    name:'fixture_data',label:'Fixture data',description:'Offline structured fixture',parameters:{type:'object',properties:{}},
    outputSchema:{type:'object',properties:{answer:{type:'number'}},required:['answer']},
    async execute(){return {content:[{type:'text',text:'TEXT-ONLY-SENTINEL'}],details:{answer:42},structuredContent:{answer:42}};},
  }]});
  t.after(()=>host.dispose());
  assert(host.session.getActiveToolNames().includes('codemode'));
  host.provider.plan({content:[call('codemode',{code:'const result = await tools.fixture_data({}); text(result);'},'fixture-codemode')]});
  await host.human('exercise real codemode'); await host.idle();
  const results=host.toolResults('codemode'); assert.equal(results.length,1);
  assert.equal(results[0].isError,false,textParts(results[0]));
  assert.match(textParts(results[0]),/"answer"\s*:\s*42/);
  assert(!textParts(results[0]).includes('TEXT-ONLY-SENTINEL'));
  const nested=host.events.find(e=>e.type==='tool_execution_end'&&e.toolName==='fixture_data');
  assert(nested?.parentToolCallId,'real nested execution hook must carry parent ID');
  assert.equal(host.toolResults('fixture_data').length,0,'nested tool has no independent transcript result');
});

test('scaffold: real manual compaction can be held and real reload invalidates old context',async t=>{
  const gate=deferred(); let compactEntered=false;
  const host=await createHostFixture({loadProduction:false,extensions:[pi=>{
    pi.on('session_before_compact',async e=>{
      compactEntered=true; await gate.promise;
      return {compaction:{summary:'offline summary',firstKeptEntryId:e.preparation.firstKeptEntryId,tokensBefore:e.preparation.tokensBefore}};
    });
  }]});
  t.after(()=>{gate.resolve(); return host.dispose();});
  for(let i=0;i<3;i++) await host.human('fixture padding '+i+' '+ 'x '.repeat(200));
  const compact=host.session.compact(); await eventually(()=>compactEntered,{description:'manual compact hook'});
  assert.equal(host.session.isIdle,false); gate.resolve(); await compact;
  assert(host.events.some(e=>e.type==='session_compact'));
  const oldContext=host.controls.ctx;
  await host.reload();
  assert(host.events.some(e=>e.type==='session_shutdown'&&e.reason==='reload'));
  assert(host.events.some(e=>e.type==='session_start'&&e.reason==='reload'));
  assert.throws(()=>oldContext.sessionManager,/stale/);
  await host.human('fixture after reload');
  assert.equal(host.session.isIdle,true);
});
