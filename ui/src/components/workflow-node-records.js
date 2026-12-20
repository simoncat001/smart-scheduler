import { shallowReactive, nextTick } from 'vue';
import { NodeRecordSession, workflowApi } from '../workflow-api.js';
import { runtimeToMonitor, workflowStateLabel } from '../workflow-monitor.js';
import { AnalysisResult } from './lazy.js';

export default {
  components: { AnalysisResult },
  props: { runtime: {type:Object, required:true} },
  data() { return { selectedId:'', record:shallowReactive(new NodeRecordSession()) }; },
  computed: {
    nodes() { return runtimeToMonitor(this.runtime).nodes; },
    selected() { return this.nodes.find(node=>node.nodeRunId===this.selectedId); },
    detail() { return this.record.detail; },
  },
  watch: {
    runtime: { deep:true, handler(value, previous) {
      if (value.run_id !== previous?.run_id) this.close();
      else if (this.selectedId && !this.record.loading) this.refresh();
    } },
  },
  beforeUnmount() { this.record.clear(); },
  methods: {
    async select(nodeRunId) {
      if (!this.nodes.some(node=>node.nodeRunId===nodeRunId)) return;
      this.selectedId=nodeRunId;
      const pending=this.refresh();
      await nextTick();
      this.$refs.detailHeading?.focus({preventScroll:true});
      this.$refs.detailHeading?.scrollIntoView({block:'start',behavior:'auto'});
      await pending;
    },
    refresh() { return this.record.load(workflowApi,this.runtime.run_id,this.selectedId); },
    close() { this.record.clear(); this.selectedId=''; },
    status(value) { return workflowStateLabel(value,this.selected?.type,this.runtime.graph.messaging_version,this.selected?.definition.completion_policy); },
    time(value) {
      if (!value) return '—';
      const normalized=/(Z|[+-]\d{2}:\d{2})$/.test(value) ? value : value+'Z';
      const date=new Date(normalized);
      return Number.isNaN(date.getTime()) ? '—' : date.toLocaleString('zh-CN',{hour12:false});
    },
    json(value) { return JSON.stringify(value ?? {},null,2); },
  },
  template:`
  <section class="panel node-records" aria-label="节点运行记录">
    <div class="section-head compact"><div><p class="section-kicker">Node Runs</p><h2>节点运行记录</h2></div><span class="pill">{{nodes.length}} 个节点实例</span></div>
    <p class="section-copy">本次流程中的每个节点均有独立记录；展开后可查看各次执行尝试。时间按本机时区显示。</p>
    <div class="wm-table-wrap"><table class="wm-table nr-table">
      <thead><tr><th>节点 / 节点实例</th><th>当前状态</th><th>最新执行序号</th><th>执行端</th><th>操作</th></tr></thead>
      <tbody><tr v-for="node in nodes" :key="node.nodeRunId || node.code" :class="{'nr-selected':selectedId && selectedId===node.nodeRunId}">
        <td><strong>{{node.title}}</strong><small class="wm-id">{{node.nodeRunId || '节点实例尚未加载'}}</small></td>
        <td><span :class="['status-badge',node.rawStatus]">{{node.statusLabel}}</span></td>
        <td>{{node.attempt ? '第 ' + node.attempt + ' 次' : '暂无执行尝试'}}</td>
        <td>{{node.definition.executor?.gateway_id || '平台内部节点'}}</td>
        <td><button class="action action-secondary" :disabled="!node.nodeRunId" :aria-label="'查看节点记录 ' + node.title" :aria-expanded="selectedId===node.nodeRunId" @click="select(node.nodeRunId)">查看执行记录 →</button></td>
      </tr></tbody>
    </table></div>
    <section v-if="selected" class="nr-detail" :aria-busy="record.loading" aria-label="节点实例详情">
      <header class="section-head compact"><div><p class="section-kicker">Node Instance / Attempts</p><h3 ref="detailHeading" tabindex="-1">{{selected.title}} · 节点实例</h3></div>
        <div class="wm-actions"><button class="action action-secondary" :disabled="record.loading" @click="refresh">刷新节点记录</button><button class="action action-secondary" @click="close">收起记录</button></div></header>
      <p class="wf-node-id">流程实例 {{runtime.run_id}}<br>节点实例 {{selected.nodeRunId}} · 节点 ID {{selected.code}}</p>
      <p v-if="record.loading" role="status">正在读取执行记录…</p>
      <p v-if="record.error" class="wf-error" role="alert">读取失败：{{record.error}}。{{detail ? '以下保留上次读取的记录，请刷新重试。' : '请刷新重试。'}}</p>
      <template v-if="detail">
        <div class="meta-grid"><span :class="['status-badge',detail.status]">{{status(detail.status)}}</span><span class="pill">固定版本 v{{detail.version}}</span><span class="pill">创建于 {{time(detail.created_at)}}</span><span class="pill">更新于 {{time(detail.updated_at)}}</span></div>
        <p v-if="detail.error" class="wf-error">{{detail.error}}</p>
        <AnalysisResult v-if="selected.type === 'inference_analysis'" :result="detail.outputs?.result" :status="detail.status" />
        <details class="nr-json"><summary>节点当前输出</summary><pre>{{json(detail.outputs)}}</pre></details>
        <h3 class="nr-attempt-heading">执行尝试 <span class="pill">{{detail.attempts.length}} 条</span></h3>
        <p v-if="!detail.attempts.length" class="nr-empty">该节点尚无执行尝试记录。等待依赖、人工审批或平台内部节点不一定生成执行端命令。</p>
        <details v-for="attempt in detail.attempts" :key="attempt.attempt_id" class="nr-attempt" :open="attempt.attempt===detail.current_attempt">
          <summary><strong>第 {{attempt.attempt}} 次执行</strong><span :class="['status-badge',attempt.status]">{{status(attempt.status)}}</span><span class="nr-attempt-time">{{time(attempt.created_at)}}</span><span class="nr-expand">展开 / 收起</span></summary>
          <div class="nr-attempt-body">
            <dl class="nr-identities"><dt>执行记录 ID</dt><dd>{{attempt.attempt_id}}</dd><dt>命令 ID</dt><dd>{{attempt.command_id}}</dd><dt>执行端 / 适配器</dt><dd>{{attempt.gateway_id || '—'}} / {{attempt.adapter_id || '—'}}</dd><dt>执行操作</dt><dd>{{attempt.operation || '—'}}</dd></dl>
            <dl class="nr-times"><div><dt>创建</dt><dd>{{time(attempt.created_at)}}</dd></div><div><dt>接收</dt><dd>{{time(attempt.accepted_at)}}</dd></div><div><dt>开始</dt><dd>{{time(attempt.started_at)}}</dd></div><div><dt>结束</dt><dd>{{time(attempt.completed_at)}}</dd></div></dl>
            <p v-if="attempt.error" class="wf-error" role="status">{{attempt.error}}</p>
            <AnalysisResult v-if="selected.type === 'inference_analysis' && attempt.outputs?.result" :result="attempt.outputs.result" :status="attempt.status" />
            <div class="nr-payloads"><details class="nr-json"><summary>输入参数</summary><pre>{{json(attempt.inputs)}}</pre></details><details class="nr-json"><summary>运行时参数</summary><pre>{{json(attempt.runtime_params)}}</pre></details><details class="nr-json"><summary>执行配置快照</summary><pre>{{json(attempt.config)}}</pre></details><details class="nr-json"><summary>执行输出</summary><pre>{{json(attempt.outputs)}}</pre></details></div>
          </div>
        </details>
      </template>
    </section>
  </section>`,
};
