import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import { saveScreenshot } from "./fixtures/browser-output.js";
import {BrowserFixture,ellipsometerGraph} from './fixtures/workflow-browser.js';
const {chromium}=createRequire(import.meta.url)('playwright');
const base=process.env.WORKFLOW_PREVIEW_URL || 'http://127.0.0.1:5193/';
const browser=await chromium.launch({headless:true,channel:'chrome'});const page=await browser.newPage({viewport:{width:1440,height:1000}});page.setDefaultTimeout(12000);
const fixture=new BrowserFixture();const errors=[];const confirmations=[];let accept=false;
fixture.drafts=[{id:'flow-closed',name:'已完成实验流程',revision:1,graph:ellipsometerGraph()},{id:'flow-live',name:'正在执行流程',revision:1,graph:ellipsometerGraph()}];
fixture.workflowRuns=[{run_id:'closed-1',workflow_id:'flow-closed',status:'completed',total_nodes:2,completed_nodes:2,started_at:'2026-10-19T00:00:00Z'},
 {run_id:'closed-2',workflow_id:'flow-closed',status:'completed',total_nodes:2,completed_nodes:2,started_at:'2026-10-19T00:00:00Z'},
 {run_id:'live-1',workflow_id:'flow-live',status:'running',total_nodes:2,completed_nodes:0,started_at:'2026-10-19T00:00:00Z'}];
page.on('pageerror',e=>errors.push(e.message));page.on('dialog',d=>{confirmations.push(d.message());return accept?d.accept():d.dismiss();});await fixture.install(page);
const deletes=()=>fixture.calls.filter(c=>c.method==='DELETE');
try {
 await page.goto(base+'?view=workflows');await page.getByRole('link',{name:'已完成实验流程',exact:true}).waitFor();
 assert.equal(await page.getByRole('button',{name:'删除流程 正在执行流程',exact:true}).isDisabled(),true);
 await page.getByRole('button',{name:'删除流程 已完成实验流程',exact:true}).click();assert.equal(deletes().length,0);
 await page.getByRole('link',{name:'已完成实验流程',exact:true}).click();
 const first=page.getByRole('button',{name:'删除运行实例 closed-1',exact:true});await first.waitFor();
 await first.click();assert.equal(deletes().length,0);
 accept=true;fixture.workflowRuns[0].status='running';
 await first.click();await page.getByRole('alert').filter({hasText:'实例仍在运行'}).waitFor();
 assert.equal(fixture.deletedRuns.size,0,'stale visible state must be rejected by API');
 fixture.workflowRuns[0].status='completed';await first.click();
 await first.waitFor({state:'detached'});await page.getByRole('button',{name:'删除运行实例 closed-2',exact:true}).waitFor();assert.equal(await page.getByRole('link',{name:'查看详情',exact:true}).count(),1);
 assert.ok(fixture.workflowRuns.some(run=>run.run_id==='closed-1'),'historical instance retained');
 await saveScreenshot(page, "instance-delete.png");
 await page.getByRole('link',{name:'返回流程列表',exact:true}).click();await page.getByRole('button',{name:'删除流程 已完成实验流程',exact:true}).waitFor();
 await page.getByRole('button',{name:'删除流程 已完成实验流程',exact:true}).click();
 await page.getByRole('link',{name:'已完成实验流程',exact:true}).waitFor({state:'detached'});
 assert.ok(fixture.deletedWorkflows.has('flow-closed'));assert.equal(fixture.drafts.length,2,'historical workflow retained');
 await page.reload();await page.getByRole('link',{name:'正在执行流程',exact:true}).waitFor();
 assert.equal(await page.getByRole('link',{name:'已完成实验流程',exact:true}).count(),0);
 await page.getByRole('link',{name:'正在执行流程',exact:true}).click();
 assert.equal(await page.getByRole('button',{name:'删除运行实例 live-1',exact:true}).isDisabled(),true);
 assert.ok(confirmations.every(text=>text.includes('历史记录')));
 assert.deepEqual(errors,[]);assert.equal(fixture.testCommands.length,0);
 console.log('PASS: both list delete actions, cancel/confirm, active disabled, server stale-state rejection, refreshed list, historical retention, reload. All APIs mocked; no equipment commands.');
} catch(error){await saveScreenshot(page, "workflow-delete-failure.png");console.error({errors,text:(await page.locator('body').innerText()).slice(0,1800)});throw error;}
finally{await browser.close();}
