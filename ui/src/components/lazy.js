import { defineAsyncComponent } from "vue";

const loadingComponent = {
  inheritAttrs: false,
  template: '<div class="empty-state" role="status">正在加载…</div>',
};
const errorComponent = {
  inheritAttrs: false,
  template: '<div class="empty-state" role="alert">页面资源加载失败，请刷新页面重试。</div>',
};

function lazyPanel(loader) {
  return defineAsyncComponent({ loader, loadingComponent, errorComponent, delay: 200, timeout: 30000 });
}

export const WorkflowBuilder = lazyPanel(() => import("./workflow-builder.js"));
export const WorkflowManager = lazyPanel(() => import("./workflow-manager.js"));
export const PlanningCenter = lazyPanel(() => import("../planning/index.js"));
export const AssistantSettings = lazyPanel(() => import("./assistant-settings.js"));
export const ExecutionDiagnosis = lazyPanel(() => import("./execution-diagnosis.js"));
export const FlowMonitorPanel = lazyPanel(() => import("./flow-monitor-panel.js"));
export const DynamicFlowPanel = lazyPanel(() => import("./dynamic-flow-panel.js"));
export const AnalysisResult = lazyPanel(() => import("./analysis-result.js"));
