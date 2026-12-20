import test from 'node:test';
import assert from 'node:assert/strict';
import * as apiModule from '../src/workflow-api.js';

test('node history cannot be replaced by a slower response for another node', async () => {
  assert.equal(typeof apiModule.NodeRecordSession, 'function');
  const session = new apiModule.NodeRecordSession();
  let resolveFirst;
  const api = { nodeRecord: (run, node) => node === 'first'
    ? new Promise(resolve => { resolveFirst = resolve; })
    : Promise.resolve({run_id:run, node_run_id:node, attempts:[{attempt:2}]}) };
  const first = session.load(api, 'run', 'first');
  await session.load(api, 'run', 'second');
  resolveFirst({run_id:'run',node_run_id:'first',attempts:[]});
  await first;
  assert.equal(session.detail.node_run_id, 'second');
  assert.equal(session.detail.attempts[0].attempt, 2);
  assert.equal(session.loading, false);
});

test('failed history refresh retains last good record and closing invalidates pending requests', async () => {
  assert.equal(typeof apiModule.NodeRecordSession, 'function');
  const session = new apiModule.NodeRecordSession();
  await session.load({nodeRecord:async()=>({run_id:'run',node_run_id:'node',attempts:[]})},'run','node');
  await session.load({nodeRecord:async()=>{throw Error('Connection lost');}},'run','node');
  assert.equal(session.detail.node_run_id, 'node');
  assert.match(session.error, /Connection lost/);
  let resolve;
  const pending = session.load({nodeRecord:()=>new Promise(r=>{resolve=r;})},'run','node');
  session.clear();
  resolve({run_id:'run',node_run_id:'node',attempts:[]});
  await pending;
  assert.equal(session.detail,null);
  assert.equal(session.loading,false);
});

test('node records read is scoped to the owning run and does not send a mutation', async () => {
  let call;
  const api = apiModule.createWorkflowApi(async(url,options)=>{
    call={url,options};return {ok:true,status:200,json:async()=>({})};
  });
  assert.equal(typeof api.nodeRecord,'function');
  await api.nodeRecord('run a','node/b');
  assert.equal(call.url,'/api/v1/executions/run%20a/workflow/nodes/node%2Fb');
  assert.equal(call.options.method,'GET');
  assert.equal(call.options.body,undefined);
});
