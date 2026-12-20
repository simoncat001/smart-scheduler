import test from 'node:test';
import assert from 'node:assert/strict';
import { WorkflowRunStart, createWorkflowApi } from '../src/workflow-api.js';
const memory = () => { const values = new Map(); return {getItem:k=>values.get(k),setItem:(k,v)=>values.set(k,v),removeItem:k=>values.delete(k)}; };
test('workflow run retries frozen revision and keeps workflow ownership',async()=>{
 const storage=memory(); const start=new WorkflowRunStart('flow-a',storage); const requests=[];
 const api={startRun:async(id,body)=>{requests.push([id,structuredClone(body)]);if(requests.length===1)throw Error('network'); return {run_id:'run-1'};}};
 await assert.rejects(start.start(api,{revision:1}));
 await assert.rejects(start.start(api,{revision:2}),/未确认/);
 const retry=new WorkflowRunStart('flow-a',storage);
 assert.equal((await retry.retry(api)).run_id,'run-1');
 assert.deepEqual(requests[0],requests[1]);
 assert.equal(new WorkflowRunStart('flow-a',storage).request,null);
 assert.equal(new WorkflowRunStart('flow-b',storage).request,null);
});
test('scoped run API uses the parent ID',async()=>{
 const calls=[]; const api=createWorkflowApi(async(url,options)=>{calls.push([url,options]);return {ok:true,status:200,json:async()=>[]};});
 await api.runs('flow a',50,10);await api.startRun('flow a',{revision:2,request_id:'key'});
 assert.equal(calls[0][0],'/api/v1/workflows/flow%20a/runs?limit=50&offset=10');
 assert.equal(calls[1][0],'/api/v1/workflows/flow%20a/runs');
});

test('copying a workflow cannot retry the source workflow pending request', async()=>{
 const {default:Builder}=await import('../src/components/workflow-builder.js');
 const {workflowApi}=await import('../src/workflow-api.js');
 const {ellipsometerGraph}=await import('./fixtures/workflow-browser.js');
 const state=Builder.data();Object.assign(state,Builder.methods);
 state.session.load({id:'source-flow',name:'source',revision:1,graph:ellipsometerGraph()});
 let sourceRetries=0;
 state.workflowStart={workflowId:'source-flow',request:{request_id:'source-pending',revision:1},retry:async()=>{sourceRetries++;return {run_id:'source-run'};}};
 state.applyNode=()=>true;state.discardAllowed=()=>true;state.selectNode=()=>{};state.syncFlow=()=>{};
 const oldWindow=globalThis.window;const oldApi=workflowApi.startRun;const navigations=[];
 globalThis.window={location:{assign:url=>navigations.push(url)}};
 workflowApi.startRun=async id=>{assert.equal(id,'copy-flow');return {run_id:'copy-run'};};
 try {
   state.forkDraft();
   state.session.load({id:'copy-flow',name:'copy',revision:1,graph:ellipsometerGraph()});state.save=async()=>{};
   await state.startTest();
   assert.equal(sourceRetries,0);assert.equal(navigations[0],'/?workflow_id=copy-flow&run_id=copy-run');
 } finally{globalThis.window=oldWindow;workflowApi.startRun=oldApi;}
});

test('ambiguous run shows pending immediately and retries original revision after refresh',async()=>{
 const {default:Manager}=await import('../src/components/workflow-manager.js');
 const {reactive,computed}=await import('vue');
 const {workflowApi}=await import('../src/workflow-api.js');
 const oldLocation=globalThis.location;const oldApi=workflowApi.startRun;const oldStorage=globalThis.sessionStorage;const navigations=[];
 globalThis.sessionStorage=memory();
 globalThis.location={search:'?workflow_id=flow-a',assign:url=>navigations.push(url)};
 const state=reactive(Manager.data());Object.assign(state,Manager.methods);
 state.workflow={revision:1};state.refresh=async()=>{};await Manager.mounted.call(state);
 const pending=computed(()=>Manager.computed.pending.call(state));Object.defineProperty(state,'pending',{get:()=>pending.value});
 const requests=[];workflowApi.startRun=async(id,request)=>{requests.push(structuredClone(request));if(requests.length===1)throw Error('response lost');return {run_id:'run-a'};};
 try {
   assert.equal(state.pending,false);await state.start();assert.equal(state.pending,true);
   state.workflow.revision=2;
   await state.start();assert.equal(requests.length,2);assert.deepEqual(requests[0],requests[1]);
   assert.equal(navigations[0],'/?workflow_id=flow-a&run_id=run-a');assert.equal(state.pending,false);
 } finally{Manager.beforeUnmount.call(state);globalThis.location=oldLocation;globalThis.sessionStorage=oldStorage;workflowApi.startRun=oldApi;}
});

test('a definitive rejection clears a restored pending request reactively',async()=>{
 const {default:Manager}=await import('../src/components/workflow-manager.js');
 const {reactive,computed}=await import('vue');
 const {workflowApi}=await import('../src/workflow-api.js');
 const oldLocation=globalThis.location,oldStorage=globalThis.sessionStorage,oldApi=workflowApi.startRun;
 globalThis.location={search:'?workflow_id=flow-a'};globalThis.sessionStorage=memory();
 globalThis.sessionStorage.setItem('workflow-run-start:flow-a',JSON.stringify({request_id:'old',revision:1}));
 const state=reactive(Manager.data());Object.assign(state,Manager.methods);state.workflow={revision:2};state.refresh=async()=>{};
 const pending=computed(()=>Manager.computed.pending.call(state));Object.defineProperty(state,'pending',{get:()=>pending.value});
 workflowApi.startRun=async()=>{throw Object.assign(Error('stale revision'),{status:409});};
 try {await Manager.mounted.call(state);assert.equal(state.pending,true);await state.start();assert.equal(state.pending,false);}
 finally {Manager.beforeUnmount.call(state);globalThis.location=oldLocation;globalThis.sessionStorage=oldStorage;workflowApi.startRun=oldApi;}
});

test('deletion API scopes instances to their workflow',async()=>{
 const calls=[];const api=createWorkflowApi(async(url,options)=>{calls.push([url,options.method]);return {ok:true,status:204};});
 await api.removeRun('flow a','run b');await api.remove('flow a',3);
 assert.deepEqual(calls,[['/api/v1/workflows/flow%20a/runs/run%20b','DELETE'],['/api/v1/workflows/flow%20a?revision=3','DELETE']]);
});

test('list deletion confirms, protects active rows and returns from an emptied last page',async()=>{
 const {default:Manager}=await import('../src/components/workflow-manager.js');
 const {workflowApi}=await import('../src/workflow-api.js');
 const oldWindow=globalThis.window,oldRemove=workflowApi.removeRun;let confirmed=false,deleted=0,refreshed=0;
 const state={workflowId:'flow-a',busy:false,error:'',offset:50,pageSize:50,rows:[{}],refresh:async()=>{refreshed++;}};
 Object.assign(state,Manager.methods);state.refresh=async()=>{refreshed++;};
 const row={run_id:'run-a',status:'completed',can_delete:true};
 globalThis.window={confirm:()=>confirmed};workflowApi.removeRun=async(flow,id)=>{assert.equal(flow,'flow-a');assert.equal(id,'run-a');deleted++;};
 try {
  await state.remove(row);assert.equal(deleted,0);
  confirmed=true;await state.remove({...row,can_delete:false});assert.equal(deleted,0);
  await state.remove(row);assert.equal(deleted,1);assert.equal(refreshed,1);assert.equal(state.offset,0);assert.equal(state.busy,false);
 }finally{globalThis.window=oldWindow;workflowApi.removeRun=oldRemove;}
});

test('a confirmed start releases its request and permits a new revision and parameters',async()=>{
 const store=memory(),action=new WorkflowRunStart('flow-a',store),calls=[];
 const api={startRun:async(id,body)=>{calls.push(structuredClone(body));return {run_id:'run-'+calls.length};}};
 assert.equal((await action.start(api,{revision:1})).run_id,'run-1');
 assert.equal(action.request,null,'confirmed request must not block the next start');
 assert.equal((await action.retry(api)).run_id,'run-1','confirmation retry still returns the confirmed run');
 assert.equal((await action.start(api,{revision:2,node_runtime_params:{experiment:{load:20}}})).run_id,'run-2');
 assert.notEqual(calls[0].request_id,calls[1].request_id);
 assert.equal(calls[1].revision,2);assert.equal(calls[1].node_runtime_params.experiment.load,20);
 assert.equal(new WorkflowRunStart('flow-a',store).request,null);
});

test('two confirmed starts with unchanged inputs create two distinct instances',async()=>{
 const action=new WorkflowRunStart('flow-a',memory()),calls=[];
 const api={startRun:async(id,body)=>{calls.push(structuredClone(body));return {run_id:'run-'+calls.length};}};
 assert.equal((await action.start(api,{revision:1})).run_id,'run-1');
 assert.equal((await action.start(api,{revision:1})).run_id,'run-2');
 assert.equal(calls.length,2);assert.notEqual(calls[0].request_id,calls[1].request_id);
});
