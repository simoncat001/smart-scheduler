import { createApp } from "vue";

import appOptions from "./app-options";
import {
  AssistantSettings, DynamicFlowPanel, ExecutionDiagnosis, FlowMonitorPanel, PlanningCenter, WorkflowBuilder, WorkflowManager,
} from "./components/lazy.js";
import WorkflowSessionHome from "./components/workflow-session-home.js";
import WorkflowNavigation from "./components/workflow-navigation.js";
import WorkflowNodeRecords from "./components/workflow-node-records.js";
import ExecutionContext from "./components/execution-context.js";
import { GitBranch } from "lucide-vue-next";
import "@vue-flow/core/dist/style.css";
import "@vue-flow/core/dist/theme-default.css";
import "./styles.css";
import "./workflow-visual.css";
import "./assistant-chat.css";
import "./draft-session-panel.css";
import "./workflow-session-home.css";
import templateDocument from "./template.html?raw";

function resolveTemplate(documentText) {
  const parsed = new DOMParser().parseFromString(documentText, "text/html");
  const root = parsed.querySelector("#app");
  return root ? root.innerHTML.trim() : documentText;
}

const app = createApp({
  ...appOptions,
  template: resolveTemplate(templateDocument),
});

app.component("FlowMonitorPanel", FlowMonitorPanel);
app.component("WorkflowSessionHome", WorkflowSessionHome);
app.component("PlanningCenter", PlanningCenter);
app.component("WorkflowManager", WorkflowManager);
app.component("WorkflowNavigation", WorkflowNavigation);
app.component("WorkflowNodeRecords", WorkflowNodeRecords);
app.component("ExecutionDiagnosis", ExecutionDiagnosis);
app.component("ExecutionContext", ExecutionContext);
app.component("AssistantSettings", AssistantSettings);
app.component("WorkflowBuilder", WorkflowBuilder);
app.component("DynamicFlowPanel", DynamicFlowPanel);
app.component("GitBranch", GitBranch);
app.mount("#app");
