/** Reusable real-host fixture plumbing; intentionally no delivery/runtime policy. */
import assert from 'node:assert/strict';
import { mkdir, readFile, readdir } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { createHook } from 'node:async_hooks';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

export function assertIsolation() {
  const root=process.env.HOST_TEST_ROOT;
  assert(root?.startsWith('/tmp/pi-processes-host-'), 'Use bash tests/host/run.sh, not an inherited agent environment');
  assert.equal(process.env.HOME,path.join(root,'home'));
  const state=path.resolve(process.env.PI_CODING_AGENT_DIR ?? '');
  const relative=path.relative(path.join(root,'agent'),state);
  assert(!relative.startsWith('..') && !path.isAbsolute(relative), 'fixture process state must stay in isolated agent root');
  for(const key of Object.keys(process.env)) assert(!/^(OPENAI|ANTHROPIC|GOOGLE|AWS|AZURE|OPENROUTER|PI_SESSION|PI_PROVIDER|PI_MODEL)/.test(key),`unsafe inherited key ${key}`);
  return root;
}
assertIsolation();
// This fixture never calls a remote transport; fail if later changes accidentally do.
globalThis.fetch=()=>{throw Error('Network forbidden by host acceptance fixture');};
// Import the installed host only after the environment and network fence.
const { createAgentSession, createCodemodeExtension, DefaultResourceLoader, ModelRuntime, SessionManager, SettingsManager } = await import('@earendil-works/pi-coding-agent');
const { AssistantMessageEventStream, getCurrentSystemPrompt } = await import('@earendil-works/pi-ai');

export function deferred() {
  let resolve;
  const promise=new Promise(r=>{resolve=r;});
  return {promise,resolve};
}
export async function eventually(predicate,{timeoutMs=5000,description='condition'}={}) {
  const deadline=Date.now()+timeoutMs;
  do { if(await predicate()) return; await delay(5); } while(Date.now()<deadline);
  throw Error(`Timed out waiting for ${description}`);
}
export const textParts=message=>typeof message.content==='string'?message.content:(message.content??[]).filter(c=>c.type==='text').map(c=>c.text).join('\n');
export const contains=(messages,text)=>messages.some(m=>textParts(m).includes(text));
export const call=(name,args,id=`fixture-${name}`)=>({type:'toolCall',id,name,arguments:args});

export class FixtureProvider {
  requests=[];
  plans=[];
  gates=new Set();
  errors=[];
  /** Plan the next real provider request. Later unspecified requests answer once, no tools. */
  plan({content=[{type:'text',text:'offline fixture response'}],hold=false,stopReason}={}) {
    const gate=hold?deferred():undefined;
    if(gate) this.gates.add(gate);
    this.plans.push({content,gate,stopReason});
    return gate;
  }
  streamSimple=(model,context,options={})=>{
    const stream=new AssistantMessageEventStream();
    const plan=this.plans.shift()??{content:[{type:'text',text:'offline fixture response'}]};
    const request={index:this.requests.length,messages:structuredClone(context.messages),system:getCurrentSystemPrompt(context.messages),aborted:false};
    this.requests.push(request);
    void (async()=>{
      const payload={messages:structuredClone(context.messages)};
      request.payload=(await options.onPayload?.(payload,model))??payload;
      await options.onResponse?.({status:200,headers:{}},model);
      if(plan.gate) {
        const aborted=deferred();
        const onAbort=()=>aborted.resolve();
        if(options.signal?.aborted) aborted.resolve();
        else options.signal?.addEventListener('abort',onAbort,{once:true});
        try { await Promise.race([plan.gate.promise,aborted.promise]); }
        finally { options.signal?.removeEventListener('abort',onAbort); this.gates.delete(plan.gate); }
      }
      request.aborted=!!options.signal?.aborted;
      const stopReason=request.aborted?'aborted':plan.stopReason??(plan.content.some(c=>c.type==='toolCall')?'toolUse':'stop');
      const message={role:'assistant',content:request.aborted?[]:structuredClone(plan.content),api:model.api,provider:model.provider,model:model.id,
        usage:{input:20,output:5,cacheRead:0,cacheWrite:0,totalTokens:25,cost:{input:0,output:0,cacheRead:0,cacheWrite:0,total:0}},stopReason,timestamp:Date.now()};
      stream.push({type:'start',partial:message});
      if(stopReason==='aborted'||stopReason==='error') {
        if(stopReason==='error') message.errorMessage='offline provider failure';
        stream.push({type:'error',reason:stopReason,error:message});
      } else stream.push({type:'done',reason:stopReason,message});
      stream.end(message);
    })().catch(error=>{
      this.errors.push(error);
      const message={role:'assistant',content:[],api:model.api,provider:model.provider,model:model.id,usage:{input:0,output:0,cacheRead:0,cacheWrite:0,totalTokens:0,cost:{input:0,output:0,cacheRead:0,cacheWrite:0,total:0}},stopReason:'error',errorMessage:String(error),timestamp:Date.now()};
      stream.push({type:'error',reason:'error',error:message}); stream.end(message);
    });
    return stream;
  };
  releaseAll() { for(const gate of this.gates) gate.resolve(); this.gates.clear(); }
}

let sequence=0;
/** Load the ACTUAL production file by default. loadProduction:false is only for fixture self-tests. */
export async function createHostFixture({loadProduction=true,codemode=false,extensions=[],customTools=[],settings={},label='case'}={}) {
  const root=assertIsolation();
  const base=path.join(root,`${++sequence}-${label}`);
  const cwd=path.join(base,'work'),agentDir=path.join(base,'agent');
  await mkdir(cwd,{recursive:true,mode:0o700}); await mkdir(agentDir,{recursive:true,mode:0o700});
  const factory=path.join(process.env.HOST_TEST_REPO,'src/index.ts');
  if(loadProduction && !existsSync(factory)) throw Error('Production factory src/index.ts not ready; fixture scaffolding is not acceptance');
  const provider=new FixtureProvider();
  const modelRuntime=await ModelRuntime.create({authPath:path.join(agentDir,'auth.json'),modelsPath:path.join(agentDir,'models.json'),modelsStorePath:path.join(agentDir,'catalog.json'),allowModelNetwork:false,refreshOnCreate:false});
  modelRuntime.registerProvider('host-fixture',{baseUrl:'http://offline.invalid',apiKey:'fixture-not-a-secret',api:'host-fixture-api',streamSimple:provider.streamSimple,models:[{id:'offline',name:'offline',reasoning:false,input:['text'],cost:{input:0,output:0,cacheRead:0,cacheWrite:0},contextWindow:100000,maxTokens:1024}]});
  const model=modelRuntime.getModel('host-fixture','offline'); assert(model);
  const events=[],contexts=[];
  const discoveryResources=[];
  const discoveryHook=createHook({init(id,type){
    if(['Timeout','FSEVENTWRAP','PROCESSWRAP','TCPWRAP','TCPSERVERWRAP'].includes(type)) {
      const stack=new Error().stack??'';
      if(stack.includes(process.env.HOST_TEST_REPO+'/src/')) discoveryResources.push({type,stack});
    }
  }});
  const controls={pi:undefined,ctx:undefined};
  const observer=pi=>{
    controls.pi=pi;
    pi.on('session_start',(e,ctx)=>{controls.ctx=ctx; events.push({type:e.type,reason:e.reason});});
    for(const type of ['input','agent_start','agent_end','agent_before_settle','agent_settled','session_tree','session_compact','session_compact_failed','session_shutdown','tool_call','tool_result','tool_execution_end']) {
      pi.on(type,(event,ctx)=>{
        controls.ctx=ctx;
        events.push({type,...event,idle:ctx.isIdle()});
      });
    }
    // Observation only: never return a changed context, prompt, or provider payload.
    pi.on('context',event=>{contexts.push(structuredClone(event.messages));});
  };
  const resourceLoader=new DefaultResourceLoader({cwd,agentDir,noExtensions:true,noSkills:true,noPromptTemplates:true,noThemes:true,
    additionalExtensionPaths:loadProduction?[factory]:[],
    agentsFilesOverride:()=>({agentsFiles:[]}),systemPromptOverride:()=> 'Offline process acceptance fixture.',
    extensionFactories:[observer,...extensions,...(codemode?[createCodemodeExtension({mode:'on'})]:[])]});
  const discoveryFiles=await discoveryTree(root);
  discoveryHook.enable();
  try { await resourceLoader.reload(); } finally { discoveryHook.disable(); }
  assert.deepEqual(resourceLoader.getExtensions().errors,[], 'extension loader errors');
  assert.deepEqual(discoveryResources,[], 'factory discovery starts no timers/watchers/processes/sockets');
  assert.deepEqual(await discoveryTree(root),discoveryFiles,'factory discovery writes no state anywhere in isolated root (excluding SDK catalog publication)');
  assert(!existsSync(path.join(agentDir,'process-jobs')),'factory discovery creates no process state');
  const sessionManager=SessionManager.create(cwd,path.join(agentDir,'sessions'));
  const {session}=await createAgentSession({cwd,agentDir,modelRuntime,model,thinkingLevel:'off',resourceLoader,customTools,
    settingsManager:SettingsManager.inMemory({defaultTools:codemode?['+codemode']:['bash'],compaction:{enabled:false,keepRecentTokens:10,reserveTokens:100},retry:{enabled:false},...settings}),sessionManager});
  const sends=[];
  const originalSend=session.sendCustomMessage.bind(session);
  session.sendCustomMessage=(message,options)=>{
    sends.push({message:structuredClone(message),options:structuredClone(options),idle:session.isIdle});
    return originalSend(message,options);
  };
  const extensionErrors=[];
  await session.bindExtensions({onError:error=>extensionErrors.push(error)});
  let disposed=false;
  const tracked=new Map();
  return {
    base,cwd,agentDir,factory,provider,session,sessionManager,events,contexts,controls,resourceLoader,sends,discoveryResources,
    initialSystemPrompt:session.systemPrompt,
    /** SDK-level Escape equivalent, not a driven TUI keypress. */
    async escape() { const restored=session.clearQueue(); await session.abort(); return restored; },
    async human(text,source='interactive') { assert(['interactive','rpc'].includes(source)); await session.prompt(text,{source}); },
    async idle() {
      // Settled handlers may defer an idle send until the next host task. Do
      // not race a scripted human/tool plan against that still-starting run.
      for(let i=0;i<100;i++) {
        await session.waitForIdle(); const count=provider.requests.length;
        await delay(5);
        if(session.isIdle&&provider.requests.length===count) return;
      }
      throw Error('host did not reach a stable idle boundary');
    },
    async reload() { await session.waitForIdle(); await session.reload(); },
    entries() { return sessionManager.getBranch(); },
    customEntries() { return sessionManager.getBranch().filter(e=>e.type==='custom_message'); },
    toolResults(name) { return sessionManager.getBranch().filter(e=>e.type==='message'&&e.message.role==='toolResult'&&(!name||e.message.toolName===name)).map(e=>e.message); },
    /** Register only PIDs deliberately created by a controlled test workload. No persisted PID adoption. */
    async trackPid(pid) { tracked.set(pid,await processIdentity(pid)); },
    async dispose() {
      if(disposed) return; disposed=true;
      provider.releaseAll();
      const failures=[];
      // Capture live descendants before shutdown while the ancestry is intact.
      // Explicit trackPid also covers children reparented after a shell exit.
      for(const [pid,identity] of await descendants(process.pid)) tracked.set(pid,identity);
      try { await session.abort(); await session.extensionRunner.emit({type:'session_shutdown',reason:'quit'}); }
      catch(error) { failures.push(error); }
      finally { session.dispose(); }
      // Give asynchronous helper exits a bounded observation window. Zombie
      // membership is not a live descendant and must not fail tree cleanup.
      for(let i=0;i<20;i++) {
        if(!(await Promise.all([...tracked].map(([pid,id])=>sameLiveProcess(pid,id)))).some(Boolean)) break;
        await delay(10);
      }
      // Independent fallback is cleanup, never evidence of plugin success.
      for(const [pid,identity] of tracked) {
        try { if(await sameLiveProcess(pid,identity)) {
          process.kill(pid,'SIGKILL'); failures.push(new Error(`plugin teardown left live owned PID ${pid}; fallback killed it`));
        } } catch(error) { if(error.code!=='ENOENT'&&error.code!=='ESRCH') failures.push(error); }
      }
      if(provider.errors.length) failures.push(...provider.errors);
      if(extensionErrors.length) failures.push(...extensionErrors.map(e=>new Error(JSON.stringify(e))));
      if(failures.length) throw new AggregateError(failures,'host fixture teardown failed');
    },
  };
}
async function processIdentity(pid) {
  assert(Number.isSafeInteger(pid)&&pid>1);
  const stat=await readFile(`/proc/${pid}/stat`,'utf8');
  // comm may contain spaces/parentheses; fields after final ')' start at stat field 3.
  return stat.slice(stat.lastIndexOf(')')+2).trim().split(/\s+/)[19]; // field 22 starttime
}

async function descendants(parent) {
  const rows=[];
  for(const name of await readdir('/proc')) {
    if(!/^\d+$/.test(name)) continue;
    try {
      const s=await readFile(`/proc/${name}/stat`,'utf8');
      const f=s.slice(s.lastIndexOf(')')+2).trim().split(/\s+/);
      rows.push({pid:Number(name),ppid:Number(f[1]),identity:f[19]});
    } catch(e) { if(e.code!=='ENOENT'&&e.code!=='ESRCH') throw e; }
  }
  const parents=new Set([parent]),result=[];
  let changed=true;
  while(changed) { changed=false; for(const r of rows) if(parents.has(r.ppid)&&!parents.has(r.pid)) { parents.add(r.pid); result.push([r.pid,r.identity]); changed=true; } }
  return result;
}

async function discoveryTree(dir) {
  let entries;
  try { entries=await readdir(dir,{withFileTypes:true}); } catch(e) { if(e.code==='ENOENT') return []; throw e; }
  const result=[];
  for(const e of entries) {
    // ModelRuntime.registerProvider publishes the fixture catalog asynchronously.
    if(e.name.startsWith('catalog.json')) continue;
    const p=path.join(dir,e.name); result.push(p);
    if(e.isDirectory()) result.push(...await discoveryTree(p));
  }
  return result.sort();
}

async function sameLiveProcess(pid,identity) {
  try {
    const s=await readFile(`/proc/${pid}/stat`,'utf8');
    const f=s.slice(s.lastIndexOf(')')+2).trim().split(/\s+/);
    return f[19]===identity&&f[0]!=='Z';
  } catch(e) { if(e.code==='ENOENT'||e.code==='ESRCH') return false; throw e; }
}
