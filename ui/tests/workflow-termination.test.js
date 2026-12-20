import test from 'node:test';
import assert from 'node:assert/strict';
import { WorkflowTermination, WorkflowApiError, createWorkflowApi } from '../src/workflow-api.js';
const storage = () => { const saved = new Map(); return {getItem:key=>saved.get(key),setItem:(key,value)=>saved.set(key,value),removeItem:key=>saved.delete(key)}; };
const token='a'.repeat(64);
test('termination survives response loss and reload with exact request and acknowledgement', async()=>{
  const store=storage(); const calls=[];
  const api={terminateRun:async(flow,run,request)=>{calls.push(structuredClone(request));if(calls.length===1)throw new WorkflowApiError(503,'lost');return {hidden:true};}};
  const action=new WorkflowTermination('flow','run',store);
  await assert.rejects(action.confirm(api,token,true));
  const restored=new WorkflowTermination('flow','run',store);
  assert.equal(restored.request.acknowledge_dispatched,true);
  await restored.retry(api);assert.equal(restored.request,null);assert.deepEqual(calls[0],calls[1]);
  assert.equal(new WorkflowTermination('flow','run',store).request,null);
});
test('stale previews are cleared, so refreshed impact needs a new confirmation',async()=>{
  const store=storage(),action=new WorkflowTermination('flow','run',store);
  await assert.rejects(action.confirm({terminateRun:async()=>{throw new WorkflowApiError(409,'changed');}},token,false));
  assert.equal(action.request,null);assert.equal(new WorkflowTermination('flow','run',store).request,null);
});
test('uncertain request cannot be replaced with another preview or acknowledgement',async()=>{
  const action=new WorkflowTermination('flow','run',storage());
  const api={terminateRun:async()=>{throw new TypeError('offline');}};
  await assert.rejects(action.confirm(api,token,false));
  await assert.rejects(action.confirm(api,'b'.repeat(64),true),/上次/);
});
test('termination routes encode ownership and preserve body',async()=>{
  const calls=[];const api=createWorkflowApi(async(url,options)=>{calls.push({url,...options});return {ok:true,json:async()=>({})};});
  await api.terminationPreview('flow/a','run/b');await api.terminateRun('flow/a','run/b',{request_id:'same'});
  assert.equal(calls[0].url,'/api/v1/workflows/flow%2Fa/runs/run%2Fb/termination-preview');
  assert.equal(calls[1].method,'POST');assert.deepEqual(JSON.parse(calls[1].body),{request_id:'same'});
});
