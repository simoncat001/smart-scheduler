import { shallowReactive, nextTick } from 'vue';
import { cloneJson } from '../workflow-graph.js';
import { pollWhileVisible } from '../visible-polling.js';
import { workflowApi, WorkflowRunStart, WorkflowTermination } from '../workflow-api.js';
import RuntimeParameterEditor from './runtime-parameter-editor.js';
import WorkflowNavigation from './workflow-navigation.js';
import { createSessionDraft, workspaceUrl } from './workflow-session-home.js';

export default {
  components: { RuntimeParameterEditor, WorkflowNavigation }, props: { theme: String }, emits: ['toggle-theme'],
  data() {
    return { workflowId:new URLSearchParams(location.search).get('workflow_id') || '', workflow:null,
      rows:[], loading:true, busy:false, error:'', offset:0, pageSize:50, timer:null,
      termination:null, terminationOpen:false, terminationView:null, terminationAck:false, terminationError:'', terminationLoading:false, terminationEpoch:0, notice:'', dialogReturnFocus:null,
      starter:null, overrides:{}, parameterErrors:{}, activeRefresh:null, refreshError:'' };
  },
  computed: { pending() { return Boolean(this.starter?.request && !this.starter?.result); } },
  mounted() {
    if (this.workflowId) {
      this.termination=shallowReactive(new WorkflowTermination(this.workflowId));
      this.starter=shallowReactive(new WorkflowRunStart(this.workflowId));
      if (this.starter.request) this.overrides=cloneJson(this.starter.request.node_runtime_params || {});
    }
    this.timer = pollWhileVisible(() => {
      if (!this.activeRefresh && !this.busy) void this.refresh(false);
    }, 8000);
    return this.refresh();
  },
  beforeUnmount() {
    this.timer?.stop();
    this.activeRefresh = null;
  },
  methods: {
    async newSession() {
      if (this.busy) return;
      this.busy = true;
      this.error = "";
      try {
        const draft = await createSessionDraft();
        window.location.assign(workspaceUrl(draft.id));
      } catch (error) { this.error = error.message; this.busy = false; }
    },
    edit(id) { return '/?view=workflow-builder&workflow_id='+encodeURIComponent(id); },
    runs(id) { return '/?view=workflow-runs&workflow_id='+encodeURIComponent(id); },
    detail(id) { return '/?workflow_id='+encodeURIComponent(this.workflowId)+'&run_id='+encodeURIComponent(id); },
    date(value) { return value ? new Date(value).toLocaleString('zh-CN',{hour12:false}) : '—'; },
    status(value) { return ({running:'运行中',completed:'已完成',failed:'失败',cancelled:'已取消',needs_attention:'待处理',cancel_requested:'正在取消',waiting_approval:'等待确认'})[value] || value; },
    async refresh(showLoading=true) {
      const request = Symbol();
      this.activeRefresh = request;
      if(showLoading)this.loading=true;
      try {
        const [workflow,rows]=await Promise.all([this.workflowId ? workflowApi.read(this.workflowId) : null,
          this.workflowId ? workflowApi.runs(this.workflowId,this.pageSize,this.offset) : workflowApi.catalog(this.pageSize,this.offset)]);
        if (this.activeRefresh !== request) return;
        this.workflow=workflow; this.rows=rows;
        this.refreshError = '';
      } catch (error) {
        if (this.activeRefresh === request) this.refreshError = error.message;
      } finally {
        if (this.activeRefresh === request) {
          this.activeRefresh = null;
          this.loading = false;
        }
      }
    },
    async page(delta) { this.offset=Math.max(0,this.offset+delta*this.pageSize); await this.refresh(); },
    canDelete(row) {
      return row.can_delete === true;
    },
    deletionHint(row) {
      return this.canDelete(row) ? '从列表移除，历史记录保留' : row.delete_block_reason || '运行尚未结束，暂不能删除';
    },
    async remove(row) {
      if (this.busy || !this.canDelete(row)) return;
      const prompt = this.workflowId
        ? '删除运行实例「' + row.run_id.slice(0,8) + '」？将从列表移除，历史记录仍会保留。'
        : '删除流程「' + row.name + '」及其 ' + row.run_count + ' 个运行实例？将从列表移除，历史记录仍会保留。';
      if (!window.confirm(prompt)) return;
      this.busy = true; this.error = '';
      try {
        if (this.workflowId) await workflowApi.removeRun(this.workflowId, row.run_id);
        else await workflowApi.remove(row.id, row.revision);
        if (this.rows.length === 1 && this.offset > 0) this.offset = Math.max(0, this.offset - this.pageSize);
        await this.refresh();
      } catch (error) { this.error = error.message; }
      finally { this.busy = false; }
    },
    async openTermination(row) {
      if (this.busy) return;
      this.dialogReturnFocus=document.activeElement;
      if (!this.termination?.request) this.termination=shallowReactive(new WorkflowTermination(this.workflowId,row.run_id));
      this.terminationOpen=true; this.terminationError=''; this.terminationView=null; this.terminationAck=false;
      await nextTick(); this.$refs.terminationClose?.focus();
      if (!this.termination.request) await this.loadTerminationPreview();
    },
    async loadTerminationPreview() {
      const epoch=++this.terminationEpoch, runId=this.termination.runId;
      this.terminationLoading=true;
      try {
        const view=await workflowApi.terminationPreview(this.workflowId,runId);
        if(epoch===this.terminationEpoch)this.terminationView=view;
      } catch(error) { if(epoch===this.terminationEpoch)this.terminationError=error.message; }
      finally { if(epoch===this.terminationEpoch)this.terminationLoading=false; }
    },
    closeTermination() {
      if(this.busy)return;
      this.terminationOpen=false; this.terminationEpoch++; this.terminationLoading=false; this.dialogReturnFocus?.focus();
    },
    trapDialog(event) {
      if(event.key==='Escape') { event.preventDefault();this.closeTermination(); }
      if(event.key!=='Tab')return;
      const buttons=[...event.currentTarget.querySelectorAll('button:not(:disabled), input:not(:disabled)')];
      const first=buttons[0],last=buttons.at(-1);
      if(event.shiftKey && document.activeElement===first) {event.preventDefault();last?.focus();}
      if(!event.shiftKey && document.activeElement===last) {event.preventDefault();first?.focus();}
    },
    async confirmTermination() {
      if(this.busy || this.terminationLoading)return;
      if(!this.termination.request && (!this.terminationView || (this.terminationView.requires_acknowledgement && !this.terminationAck)))return;
      this.busy=true; this.terminationError='';
      try {
        if(this.termination.request) await this.termination.retry(workflowApi);
        else await this.termination.confirm(workflowApi,this.terminationView.confirmation_token,this.terminationAck);
        this.terminationOpen=false;
        this.notice='实例已终止并从列表移除，历史记录已保留。设备实际停止状态需单独核实。';
        if(this.rows.length===1 && this.offset>0)this.offset=Math.max(0,this.offset-this.pageSize);
        await this.refresh();
      } catch(error) {
        this.terminationError=error.message;
        if(!this.termination.request) {
          this.terminationView=null; this.terminationAck=false;
          await this.loadTerminationPreview();
        }
      } finally {this.busy=false;}
    },
    async start() {
      if(this.busy)return;
      this.busy=true; this.error='';
      try {
        if(Object.values(this.parameterErrors).some(Boolean))throw Error('请先修正运行参数');
        const result=this.pending ? await this.starter.retry(workflowApi) : await this.starter.start(workflowApi,{revision:this.workflow.revision,node_runtime_params:this.overrides});
        location.assign(this.detail(result.run_id));
      } catch(error) { this.error=error.message; }
      finally { this.busy=false; }
    },
  },
  template:`
  <main class="shell workflow-management" :data-theme="theme">
    <WorkflowNavigation :workflow-id="workflowId" />
    <header class="panel wm-heading">
      <div>
        <p class="eyebrow">{{workflowId ? 'Workflow Instances' : 'Workflow Management'}}</p>
        <h1>{{workflowId ? (workflow?.name || '读取流程…') : '流程列表'}}</h1>
        <p class="section-copy">{{workflowId ? '每次运行生成独立实例，保留启动时的节点配置与参数。' : '先管理流程，再进入流程查看各次运行及执行状态。'}}</p>
      </div>
      <div class="wm-actions">
        <a class="action action-secondary" href="/?view=planning">智能调度中心</a>
        <button class="action action-secondary" @click="$emit('toggle-theme')">{{theme==='dark'?'浅色主题':'深色主题'}}</button>
        <template v-if="!workflowId"><a class="action action-secondary" href="/?view=workflow-builder&new=1">新建流程</a>
          <button class="action action-primary" type="button" :disabled="busy" @click="newSession">新建会话</button></template>
        <template v-else><a class="action action-secondary" :href="edit(workflowId)">编辑流程</a>
          <button class="action action-primary" :disabled="busy || loading || !workflow" @click="start">{{busy ? '正在提交…' : pending ? '确认上次运行' : '启动运行'}}</button></template>
      </div>
    </header>
    <div v-if="error || refreshError" class="panel message error" role="alert">{{error || refreshError}} <button class="action action-secondary" @click="error='';refresh()">重新读取</button></div>
    <p v-if="notice" class="panel message" role="status">{{notice}}</p>
    <div v-if="termination?.request && !terminationOpen" class="panel message" role="status">上次终止清理的结果尚未确认。<button class="action action-secondary" @click="openTermination({run_id:termination.runId})">确认上次清理</button></div>
    <section v-if="workflow" class="panel wm-parameters">
      <div class="wm-actions"><span class="pill">{{workflow.graph.nodes.length}} 个节点</span><span class="pill">执行端与默认参数由流程定义</span></div>
      <details><summary>本次运行参数（可选）</summary><p class="section-copy">只填写本次需要调整的项；未填写的参数使用节点默认值。</p>
        <details v-for="node in workflow.graph.nodes.filter(node => node.executor)" :key="node.id" class="wf-details"><summary>{{node.label}}</summary>
          <RuntimeParameterEditor v-model="overrides[node.id]" :defaults="node.runtime_params || {}" override :disabled="busy || pending" :label="node.label + ' 本次参数'" @validity="parameterErrors[node.id]=$event" />
        </details>
      </details>
      <p v-if="pending" class="section-copy" role="status">上次请求尚未确认。再次确认会查询同一次运行，避免重复启动。</p>
    </section>
    <section class="panel wm-list">
      <div class="section-head compact"><div><p class="section-kicker">{{workflowId?'Run Instances':'Workflows'}}</p><h2>{{workflowId?'运行实例列表':'已保存流程'}}</h2></div><button class="action action-secondary" :disabled="loading" @click="error='';refresh()">刷新列表</button></div>
      <p v-if="loading" role="status">正在读取…</p>
      <div v-else-if="!rows.length" class="wm-empty">{{workflowId?'该流程尚无运行实例。点击“启动运行”创建第一条记录。':'暂无流程。点击“新建流程”开始编排。'}}</div>
      <div v-else class="wm-table-wrap"><table class="wm-table">
        <thead v-if="!workflowId"><tr><th>流程名称</th><th>节点</th><th>运行总数</th><th>正在运行</th><th>最近运行</th><th>操作</th></tr></thead>
        <thead v-else><tr><th>运行实例</th><th>执行状态</th><th>节点进度</th><th>开始时间</th><th>结束时间</th><th>操作</th></tr></thead>
        <tbody v-if="!workflowId"><tr v-for="row in rows" :key="row.id"><td><a class="wm-name" :href="runs(row.id)">{{row.name}}</a><small class="wm-id">{{row.id.slice(0,8)}}</small></td><td>{{row.node_count}}</td><td>{{row.run_count}}</td><td><span class="pill">{{row.running_count}}</span></td><td>{{date(row.last_run_at)}}</td><td><div class="wm-actions"><a :href="runs(row.id)">运行实例</a><a :href="edit(row.id)">编辑</a><span :title="deletionHint(row)"><button class="wm-delete" :disabled="busy || !canDelete(row)" :aria-label="'删除流程 ' + row.name" @click="remove(row)">删除</button></span></div></td></tr></tbody>
        <tbody v-else><tr v-for="row in rows" :key="row.run_id"><td><a class="wm-name" :href="detail(row.run_id)">{{row.run_id.slice(0,8)}}</a></td><td><span :class="['status-badge',row.status]">{{status(row.status)}}</span></td><td><div class="wm-progress"><span>{{row.completed_nodes}} / {{row.total_nodes}}</span><progress :value="row.completed_nodes" :max="Math.max(1,row.total_nodes)" :aria-label="'节点完成进度 ' + row.completed_nodes + ' / ' + row.total_nodes"></progress></div></td><td>{{date(row.started_at)}}</td><td>{{date(row.finished_at)}}</td><td><div class="wm-actions"><a :href="detail(row.run_id)">查看详情</a><button v-if="!canDelete(row)" class="wm-delete" :disabled="busy" @click="openTermination(row)">终止并清理</button><span :title="deletionHint(row)"><button class="wm-delete" :disabled="busy || !canDelete(row)" :aria-label="'删除运行实例 ' + row.run_id.slice(0,8)" @click="remove(row)">删除</button></span></div></td></tr></tbody>
      </table></div>
      <div class="wm-pagination"><span>第 {{Math.floor(offset/pageSize)+1}} 页 · 本页 {{rows.length}} 条</span><button class="action action-secondary" :disabled="loading || offset===0" @click="page(-1)">上一页</button><button class="action action-secondary" :disabled="loading || rows.length<pageSize" @click="page(1)">下一页</button></div>
    </section>
    <div v-if="terminationOpen" class="wf-dialog-backdrop" @keydown="trapDialog">
      <section class="wf-dialog wm-termination" role="dialog" aria-modal="true" aria-labelledby="termination-title" :aria-busy="busy || terminationLoading">
        <header><h2 id="termination-title">终止并清理实例</h2><button ref="terminationClose" class="action action-secondary" :disabled="busy" @click="closeTermination">关闭</button></header>
        <p class="section-copy">实例 {{termination.runId.slice(0,8)}} · 停止本实例后续节点调度，从列表移除，历史记录保留。</p>
        <p v-if="terminationLoading" role="status">正在核对消息状态…</p>
        <template v-else-if="termination.request"><p>上次请求的结果尚未确认。继续将核对同一次操作，避免重复清理。</p><p class="section-copy">已发出或发送中的命令可能已到达执行端，平台清理不能确认设备停止。</p></template>
        <template v-else-if="terminationView">
          <dl class="wm-impact"><div><dt>平台待发命令</dt><dd>{{terminationView.pending_command_count}} 条 · 将作废</dd></div><div><dt>已发送命令</dt><dd>{{terminationView.sent_command_count}} 条 · 保留记录</dd></div><div><dt>发送结果待核实</dt><dd>{{terminationView.delivery_uncertain_count}} 条 · 可能已送达</dd></div></dl>
          <p class="section-copy">仅处理本实例。已进入 Kafka 的命令无法通过此操作撤回；设备可能仍会执行，需要在执行端核实。</p>
          <label v-if="terminationView.requires_acknowledgement" class="wm-ack"><input type="checkbox" v-model="terminationAck" :disabled="busy"><span>我已了解：平台实例终止不代表设备已停止。</span></label>
        </template>
        <p v-if="terminationError" class="message error" role="alert">{{terminationError}}</p>
        <footer class="wm-actions"><button class="action action-secondary" :disabled="busy" @click="closeTermination">返回</button><button class="action" :disabled="busy || terminationLoading || (!termination.request && (!terminationView || (terminationView.requires_acknowledgement && !terminationAck)))" @click="confirmTermination">{{busy ? '正在处理…' : termination.request ? '确认上次操作' : '确认终止并清理'}}</button></footer>
      </section>
    </div>
    <a class="wm-legacy" href="/?view=dashboard">高级调度监控</a>
  </main>`,
};
