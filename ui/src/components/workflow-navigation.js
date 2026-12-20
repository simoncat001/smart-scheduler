export default {
  props: { workflowId: String, runId: String },
  template: `
    <nav class="workflow-navigation" aria-label="流程与运行导航">
      <a class="wn-back" href="/">会话首页</a>
      <span class="wn-separator" aria-hidden="true">/</span>
      <a v-if="workflowId || runId" class="wn-back" href="/?view=workflows"><span aria-hidden="true">←</span>返回流程列表</a>
      <span v-else class="wn-current" aria-current="page"><span class="wn-number">1</span>流程列表<span class="wn-current-label">当前页面</span></span>
      <span class="wn-separator" aria-hidden="true">/</span>
      <a v-if="workflowId && runId" class="wn-back" :href="'/?view=workflow-runs&workflow_id=' + encodeURIComponent(workflowId)"><span aria-hidden="true">←</span>返回实例列表</a>
      <span v-else-if="workflowId" class="wn-current" aria-current="page"><span class="wn-number">2</span>实例列表<span class="wn-current-label">当前页面</span></span>
      <span v-else class="wn-unavailable" title="从下方流程列表选择一个流程"><span class="wn-number">2</span>实例列表<span class="wn-hint">选择流程后进入</span></span>
      <span class="wn-separator" aria-hidden="true">/</span>
      <span v-if="runId" class="wn-current" aria-current="page"><span class="wn-number">3</span>运行详情<span class="wn-current-label">当前页面</span></span>
      <span v-else class="wn-unavailable" title="选择一个运行实例查看详情"><span class="wn-number">3</span>运行详情<span class="wn-hint">选择实例后进入</span></span>
    </nav>`,
};
