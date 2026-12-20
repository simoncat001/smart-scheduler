import { workflowApi } from "../workflow-api.js";
import { workflowStateLabel } from "../workflow-monitor.js";

export default {
  name: "ExecutionContext",
  props: {
    runId: { type: String, required: true },
    runtime: { type: Object, default: null },
  },
  data() {
    return { context: null, loading: false, error: "", active: true };
  },
  computed: {
    nodeDefinitions() {
      return new Map((this.runtime?.graph?.nodes || []).map(node => [node.id, node]));
    },
  },
  mounted() { void this.refresh(); },
  beforeUnmount() { this.active = false; },
  methods: {
    async refresh() {
      if (this.loading) return;
      const runId = this.runId;
      this.loading = true;
      try {
        const context = await workflowApi.runContext(runId);
        if (!this.active || this.runId !== runId) return;
        if (context?.run_id !== runId) throw new Error("上下文与当前运行不匹配");
        this.context = context;
        this.error = "";
      } catch (error) {
        if (this.active && this.runId === runId) this.error = error.message;
      } finally {
        if (this.active) this.loading = false;
      }
    },
    nodeStatus(node) {
      const definition = this.nodeDefinitions.get(node.node_id);
      const label = workflowStateLabel(node.status, definition?.type, this.runtime?.graph?.messaging_version, definition?.completion_policy);
      return label === "状态未知" ? node.status : label;
    },
  },
  template: `
    <section class="panel monitor-panel execution-context" aria-labelledby="run-context-title">
      <header class="section-head compact">
        <h2 id="run-context-title">运行上下文</h2>
        <span v-if="context" class="pill">运行事实 v{{ context.revision }} · {{ context.status }}</span>
      </header>
      <p v-if="error" class="wf-error" role="status">上下文读取失败（{{ error }}）。{{ context ? '以下显示上次读取的版本。' : '可刷新详情重试。' }}</p>
      <p v-else-if="!context" class="meta-line" role="status">正在读取上下文…</p>
      <template v-if="context">
        <div class="context-summary">
          <h3>模型摘要</h3>
          <p v-if="context.summary_status === 'failed'" class="wf-error" role="status">v{{ context.revision }} 的摘要生成失败，自动重试次数已用尽。</p>
          <p v-else-if="context.summary_status === 'pending'" class="meta-line">等待生成 v{{ context.revision }} 的摘要</p>
          <p v-else-if="context.summary_status === 'historical'" class="meta-line">此历史运行尚无模型摘要</p>
          <template v-if="context.summary">
            <span class="meta-line">基于运行事实 v{{ context.summary_revision }}{{ context.summary_revision < context.revision ? '，尚未包含最新变化' : '' }}</span>
            <p>{{ context.summary }}</p>
          </template>
          <p v-else-if="!context.summary_status" class="meta-line">暂无模型摘要</p>
        </div>
        <details class="context-records">
          <summary>节点状态（{{ context.node_count }}）</summary>
          <p v-if="!context.nodes.length" class="meta-line">暂无节点记录</p>
          <template v-else>
            <p v-if="context.nodes.length < context.node_count" class="meta-line">显示 {{ context.nodes.length }} 个节点</p>
            <div class="wm-table-wrap"><table class="wm-table">
              <thead><tr><th>节点</th><th>状态</th><th>执行序号</th></tr></thead>
              <tbody><tr v-for="node in context.nodes" :key="node.node_id">
                <td>{{ nodeDefinitions.get(node.node_id)?.label || node.node_id }}</td>
                <td>{{ nodeStatus(node) }}<small v-if="Number.isFinite(node.progress)" class="wm-id">上报进度 {{ node.progress }}</small></td>
                <td>{{ node.attempt ?? '—' }}</td>
              </tr></tbody>
            </table></div>
          </template>
        </details>
        <details class="context-records">
          <summary>数据包（{{ context.package_count }}）</summary>
          <p v-if="!context.packages.length" class="meta-line">暂无数据包记录</p>
          <template v-else>
            <p v-if="context.packages.length < context.package_count" class="meta-line">显示 {{ context.packages.length }} 个数据包</p>
            <div class="wm-table-wrap"><table class="wm-table">
              <thead><tr><th>数据包标识</th><th>仪器</th><th>来源节点</th><th>执行序号</th><th>校验状态</th></tr></thead>
              <tbody><tr v-for="item in context.packages" :key="JSON.stringify([item.source, item.id, item.node_id, item.attempt, item.port])">
                <td>{{ item.id }}<small v-if="item.source" class="wm-id">{{ item.source === 'node_output' ? '节点输出' : item.source === 'data_package' ? '登记数据包' : item.source }}</small>
                  <small v-if="item.source_artifact_id" class="wm-id">原始数据 {{ item.source_artifact_id }}</small></td>
                <td>{{ item.instrument_code || '—' }}</td>
                <td>{{ nodeDefinitions.get(item.node_id)?.label || item.node_id || '—' }}<small v-if="item.port" class="wm-id">输出端口 {{ item.port }}</small></td>
                <td>{{ item.attempt ?? '—' }}</td><td>{{ item.validation_status || '—' }}</td>
              </tr></tbody>
            </table></div>
          </template>
        </details>
        <details v-if="context.previous_round" class="context-records">
          <summary>上一轮传入的上下文</summary>
          <p><a :href="'/?run_id=' + encodeURIComponent(context.previous_round.run_id)">{{ context.previous_round.run_id }}</a></p>
          <p class="meta-line">运行事实 v{{ context.previous_round.revision }} · {{ context.previous_round.status }} · {{ context.previous_round.package_count }} 个数据包</p>
          <p v-if="context.previous_round.summary" class="context-inherited-summary">
            <span class="meta-line">上轮模型摘要（基于 v{{ context.previous_round.summary_revision }}）</span>
            {{ context.previous_round.summary }}
          </p>
          <p v-else class="meta-line">上轮未传入模型摘要</p>
        </details>
      </template>
    </section>`,
};
