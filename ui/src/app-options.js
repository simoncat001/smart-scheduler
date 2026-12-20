import { requestJson, workflowApi } from "./workflow-api.js";
import { runtimeToMonitor } from "./workflow-monitor.js";
import { pollWhileVisible } from "./visible-polling.js";

const legacyCharacterizations = new Map([
  ["xrd", {
    label: "XRD",
    title: "XRD 表征",
    linkKey: "xrd",
    linkY: 18,
    waitingText: "等待 XRD 上传",
    completedText: "XRD 批次已完成",
    timelineText: "结构批次已上传",
  }],
  ["eds", {
    label: "EDS",
    title: "EDS 表征",
    linkKey: "eds",
    linkY: 50,
    waitingText: "等待 EDS 上传",
    completedText: "EDS 批次已完成",
    timelineText: "成分批次已上传",
  }],
  ["nanoindentation", {
    label: "纳米压痕",
    title: "纳米压痕",
    linkKey: "nano",
    linkY: 82,
    waitingText: "等待纳米压痕上传",
    completedText: "纳米压痕批次已完成",
    timelineText: "硬度批次已上传",
  }],
]);

function resolveDetailRunId() {
  const params = new URLSearchParams(window.location.search);
  return params.get("run_id") || "";
}

function resolveThemeMode() {
  const stored = window.localStorage.getItem("smart_scheduler_theme");
  return stored === "dark" ? "dark" : "light";
}

const appOptions = {
  data() {
    const params = new URLSearchParams(window.location.search);
    const view = params.get("view");
    const isSessionHomeMode = !view && !params.get("workflow_id") && !params.get("run_id");
    return {
      themeMode: resolveThemeMode(),
      isSessionHomeMode,
      isWorkflowBuilderMode: view === "workflow-builder",
      isAssistantSettingsMode: view === "assistant-settings",
      isPlanningMode: view === "planning",
      isWorkflowManagementMode: !isSessionHomeMode && !["workflow-builder", "planning", "dashboard", "assistant-settings"].includes(view) && !resolveDetailRunId(),
      workflowHealth: null,
      detailRunId: resolveDetailRunId(),
      executionDetail: null,
      executionSamplePlan: null,
      loadingDetailRunId: "",
      detailRefreshEpoch: 0,
      dashboardRefresh: null,
      schedules: [],
      executions: [],
      pendingExecutions: [],
      scheduleForm: { name: "", target: "", interval: 1800 },
      scheduleCreationPending: false,
      scheduleCreationMessage: null,
      autoRefreshEnabled: true,
      recentTimelineExpanded: false,
      message: {
        text: "准备就绪。",
        tone: "neutral",
      },
      lastUpdatedAt: null,
      refreshTimer: null,
    };
  },

  computed: {
    isExecutionDetailMode() {
      return Boolean(this.detailRunId);
    },

    detailExecution() {
      const execution = this.executionDetail?.execution;
      return execution?.id === this.detailRunId ? execution : null;
    },

    detailDataPackages() {
      return this.detailExecution ? this.executionDetail.data_packages || [] : [];
    },

    detailEvents() {
      return this.detailExecution ? this.executionDetail.events || [] : [];
    },

    lastUpdatedText() {
      if (!this.lastUpdatedAt) {
        return "等待首次同步";
      }
      return `最近同步 ${this.formatTime(this.lastUpdatedAt)}`;
    },

    activeSchedule() {
      const activeSchedules = this.schedules.filter((item) => item.status === "active");
      if (activeSchedules.length) {
        return [...activeSchedules].sort(
          (left, right) =>
            new Date(right.updated_at || right.last_dispatched_at || 0).getTime() -
            new Date(left.updated_at || left.last_dispatched_at || 0).getTime()
        )[0];
      }

      const awaitingSchedules = this.schedules.filter((item) => item.awaiting_feedback);
      if (awaitingSchedules.length) {
        return [...awaitingSchedules].sort(
          (left, right) =>
            new Date(right.updated_at || right.last_dispatched_at || 0).getTime() -
            new Date(left.updated_at || left.last_dispatched_at || 0).getTime()
        )[0];
      }

      const latestExecutionScheduleId = this.executions[0]?.schedule_id || null;
      if (latestExecutionScheduleId) {
        const matched = this.schedules.find((item) => item.id === latestExecutionScheduleId);
        if (matched) {
          return matched;
        }
      }

      return (
        [...this.schedules].sort(
          (left, right) =>
            new Date(right.updated_at || right.last_dispatched_at || 0).getTime() -
            new Date(left.updated_at || left.last_dispatched_at || 0).getTime()
        )[0] || null
      );
    },

    activeScheduleId() {
      return this.activeSchedule?.id || null;
    },

    sortedPendingExecutions() {
      const pendingExecutions = this.activeScheduleId
        ? this.pendingExecutions.filter((item) => item.schedule_id === this.activeScheduleId)
        : this.pendingExecutions;

      return [...pendingExecutions].sort((left, right) => {
        const leftActivity = this.uploadActivityTimestamp(left);
        const rightActivity = this.uploadActivityTimestamp(right);
        if (leftActivity !== null || rightActivity !== null) {
          return (rightActivity || 0) - (leftActivity || 0);
        }
        return new Date(right.updated_at || right.dispatched_at || 0).getTime()
          - new Date(left.updated_at || left.dispatched_at || 0).getTime();
      });
    },

    currentMonitorDisplayExecution() {
      return this.sortedPendingExecutions[0]
        || this.executions.find((item) => item.schedule_id === this.activeScheduleId)
        || this.executions[0]
        || null;
    },

    currentRoundProgress() {
      const monitor = this.executionMonitor(this.currentMonitorDisplayExecution);
      if (!monitor) return null;
      const completed = monitor.completed ?? monitor.nodes.filter(node => node.status === "completed").length;
      const total = monitor.total ?? monitor.nodes.length;
      const percent = total ? Math.round((completed / total) * 100) : monitor.status === "completed" ? 100 : 0;
      return { percent };
    },
  },

  watch: {
    autoRefreshEnabled() {
      this.syncAutoRefresh();
    },
    themeMode(value) {
      this.applyThemeMode(value);
    },
  },

  mounted() {
    this.applyThemeMode(this.themeMode);
    if (this.isSessionHomeMode || this.isPlanningMode || this.isWorkflowBuilderMode || this.isWorkflowManagementMode || this.isAssistantSettingsMode) return;
    if (this.isExecutionDetailMode) {
      void this.refreshExecutionDetail();
    } else {
      void this.refreshDashboard();
    }
    this.syncAutoRefresh();
  },

  beforeUnmount() {
    this.detailRefreshEpoch++;
    this.dashboardRefresh = null;
    this.refreshTimer?.stop();
    this.refreshTimer = null;
  },

  methods: {
    applyThemeMode(mode) {
      const normalized = mode === "dark" ? "dark" : "light";
      document.documentElement.dataset.theme = normalized;
      document.body.classList.toggle("theme-dark", normalized === "dark");
      document.body.classList.toggle("theme-light", normalized === "light");
      window.localStorage.setItem("smart_scheduler_theme", normalized);
    },

    toggleTheme() {
      this.themeMode = this.themeMode === "dark" ? "light" : "dark";
    },

    executionObservation(execution) {
      return execution?.feedback_observation || {};
    },

    instrumentObservationParsed(instrumentCode, observation) {
      if (!observation || typeof observation !== "object") {
        return false;
      }
      if (instrumentCode === "xrd") {
        return Boolean(
          String(observation.xrd_phase || "").trim() || String(observation.xrd_note || "").trim()
        );
      }
      if (instrumentCode === "eds") {
        return this.hasMeasuredComposition(observation);
      }
      if (instrumentCode === "nanoindentation") {
        return observation.hardness_gpa !== undefined && observation.hardness_gpa !== null;
      }
      if (instrumentCode === "magnetron_sputtering") {
        return Boolean(
          observation.deposition_completed ||
            observation.deposition_sample_id ||
            observation.sputter_run_id
        );
      }
      return false;
    },

    executionFeedbackSnapshot(execution) {
      const snapshot = execution?.feedback_snapshot;
      if (snapshot && typeof snapshot === "object") {
        return snapshot;
      }

      const observation = this.executionObservation(execution);
      const workflowProgress =
        observation.workflow_progress && typeof observation.workflow_progress === "object"
          ? observation.workflow_progress
          : execution?.dispatch_payload?.workflow_run &&
              typeof execution.dispatch_payload.workflow_run === "object"
            ? execution.dispatch_payload.workflow_run
            : null;

      if (!workflowProgress) {
        return null;
      }

      return {
        execution_id: execution?.id || "",
        closed_loop_ready: Boolean(observation.closed_loop_ready || workflowProgress.is_complete),
        current_step: workflowProgress.current_step || null,
        current_output: workflowProgress.current_output || null,
        completed_count: Number(workflowProgress.completed_count || 0),
        total_steps: Number(
          workflowProgress.total_steps ||
            (Array.isArray(workflowProgress.steps) ? workflowProgress.steps.length : 0)
        ),
        completion_ratio: Number(workflowProgress.completion_ratio || 0),
        missing_steps: Array.isArray(workflowProgress.missing_steps)
          ? workflowProgress.missing_steps
          : [],
        workflow_progress: workflowProgress,
      };
    },

    executionInstrumentStateMap(execution) {
      const stateMap = {};
      const structuredStates = Array.isArray(execution?.instrument_states)
        ? execution.instrument_states
        : [];

      for (const row of structuredStates) {
        if (!row?.instrument_code) {
          continue;
        }
        stateMap[row.instrument_code] = {
          instrument_code: row.instrument_code,
          component_id: row.component_id || "",
          status: this.normalizedUploadStatus(row),
          triggered_at: row.triggered_at || null,
          uploaded_at: row.uploaded_at || null,
          parsed_at: row.parsed_at || null,
          failed_at: row.failed_at || null,
          collected_at: row.collected_at || null,
          note: row.note || "",
          error_message: row.error_message || "",
        };
      }

      const observation = this.executionObservation(execution);
      const legacyUploads = observation.instrument_uploads || {};

      for (const [instrumentCode, uploadState] of Object.entries(legacyUploads)) {
        if (stateMap[instrumentCode]) {
          continue;
        }
        if (!uploadState || typeof uploadState !== "object") {
          continue;
        }

        let status = this.normalizedUploadStatus(uploadState);
        const parsedByObservation = this.instrumentObservationParsed(instrumentCode, observation);
        if (status !== "failed" && parsedByObservation) {
          status = "parsed";
        }

        stateMap[instrumentCode] = {
          instrument_code: instrumentCode,
          component_id: uploadState.component_id || "",
          status,
          triggered_at:
            uploadState.triggered_at ||
            uploadState.uploaded_at ||
            uploadState.failed_at ||
            uploadState.collected_at ||
            null,
          uploaded_at:
            uploadState.uploaded_at ||
            (status === "parsed" ? uploadState.collected_at || null : null),
          parsed_at:
            uploadState.parsed_at ||
            (status === "parsed"
              ? uploadState.uploaded_at || uploadState.collected_at || null
              : null),
          failed_at: uploadState.failed_at || null,
          collected_at: uploadState.collected_at || null,
          note: uploadState.note || "",
          error_message: uploadState.error_message || uploadState.error || "",
        };
      }

      return stateMap;
    },

    uploadActivityTimestamp(execution) {
      const uploads = this.executionInstrumentStateMap(execution);
      let latest = null;
      for (const upload of Object.values(uploads)) {
        if (!upload || typeof upload !== "object") {
          continue;
        }
        for (const key of [
          "parsed_at",
          "uploaded_at",
          "failed_at",
          "triggered_at",
          "collected_at",
        ]) {
          const value = upload[key];
          if (!value) {
            continue;
          }
          const timestamp = new Date(value).getTime();
          if (Number.isFinite(timestamp) && (latest === null || timestamp > latest)) {
            latest = timestamp;
          }
        }
      }
      return latest;
    },

    setMessage(text, tone = "neutral") {
      this.message = { text, tone };
    },

    statusLabel(status) {
      const labels = {
        active: "Active",
        paused: "Paused",
        awaiting_feedback: "待上传",
        success: "Success",
        partial: "Partial",
        failure: "Failure",
        timeout: "Timeout",
      };
      return labels[status] || status;
    },

    stageStateLabel(status, code = "") {
      if (legacyCharacterizations.has(code) && ["current", "triggered", "pending"].includes(status)) {
        return "待上传";
      }
      const labels = {
        completed: "已完成",
        current: "进行中",
        triggered: "已触发",
        uploaded: "已完成",
        pending: "待上传",
        failed: "失败",
      };
      return labels[status] || status;
    },

    formatDateTime(value) {
      if (!value) {
        return "-";
      }
      return new Intl.DateTimeFormat("zh-CN", {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      }).format(new Date(value));
    },

    formatTime(value) {
      return new Intl.DateTimeFormat("zh-CN", {
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      }).format(value);
    },

    findSchedule(scheduleId) {
      return this.schedules.find((item) => item.id === scheduleId) || null;
    },

    workflowSummary(execution) {
      const monitor = this.executionMonitor(execution);
      if (!monitor) return "未定义工序计划";
      return monitor.summary || `已完成 ${monitor.completed}/${monitor.total} 个节点`;
    },

    workflowMissingText(execution) {
      if (execution?.workflow_runtime?.graph) return runtimeToMonitor(execution.workflow_runtime).hint || "流程已完成";
      if (execution?.dispatch_payload?.workflow_version_id) return "固定版本流程图未加载";
      return this.executionMonitor(execution)?.hint || "当前无缺失步骤";
    },

    executionRound(execution) {
      return execution?.dispatch_payload?.experiment_round_index || execution.attempt || "-";
    },

    executionBatch(execution) {
      return (
        execution?.dispatch_payload?.experiment_batch_id ||
        execution?.dispatch_payload?.sample_batch ||
        "-"
      );
    },

    scheduleName(execution) {
      return this.findSchedule(execution.schedule_id)?.name || execution.schedule_id;
    },

    normalizedUploadStatus(uploadState) {
      const status = String(uploadState?.status || "").trim().toLowerCase();
      if (status === "success") {
        return "uploaded";
      }
      return status || "pending";
    },

    uploadFailureDetail(uploadState, fallbackTitle) {
      const failedAt = uploadState?.failed_at
        ? `上传失败 ${this.formatDateTime(uploadState.failed_at)}`
        : `${fallbackTitle} 上传失败`;
      const note = String(uploadState?.note || "").trim();
      return note ? `${failedAt}，${note}` : failedAt;
    },

    hasMeasuredComposition(observation) {
      const measured = observation?.measured_composition_at_percent;
      if (
        measured &&
        Object.values(measured).some((value) => value !== null && value !== undefined && value !== "")
      ) {
        return true;
      }

      return ["eds_ti_at", "eds_zr_at", "eds_nb_at", "eds_v_at"].some(
        (key) => observation?.[key] !== null && observation?.[key] !== undefined && observation?.[key] !== ""
      );
    },

    executionMonitor(execution) {
      if (execution?.workflow_runtime?.graph) return runtimeToMonitor(execution.workflow_runtime);
      if (execution?.dispatch_payload?.workflow_version_id) return null;
      if (!execution) {
        return null;
      }

      const observation = this.executionObservation(execution);
      const uploads = this.executionInstrumentStateMap(execution);
      const feedbackSnapshot = this.executionFeedbackSnapshot(execution);
      const workflowProgress = feedbackSnapshot?.workflow_progress;
      const steps = Array.isArray(workflowProgress?.steps) ? workflowProgress.steps : [];
      const workflowStepStatus = Object.fromEntries(
        steps
          .filter((step) => step?.code)
          .map((step) => [step.code, step.status])
      );
      const components = execution.dispatch_payload?.instrument_components || {};
      const prepComplete = Boolean(
        execution.dispatched_at ||
          execution.scheduled_for ||
          execution.id ||
          execution.dispatch_payload?.experiment_batch_id
      );

      const characterizations = Array.from(legacyCharacterizations, ([code, instrument]) => {
        const upload = uploads[code];
        const uploadStatus = this.normalizedUploadStatus(upload);
        return {
          ...instrument,
          code,
          upload,
          failed: uploadStatus === "failed",
          complete: uploadStatus !== "failed" && (workflowStepStatus[code] === "completed" ||
            uploadStatus === "parsed" || Boolean(upload?.uploaded_at || upload?.parsed_at)),
        };
      });
      const failedCharacterizations = characterizations.filter((item) => item.failed).map((item) => item.label);
      const missingCharacterizations = characterizations.filter((item) => !item.complete).map((item) => item.label);
      const characterizationCompleteCount = characterizations.length - missingCharacterizations.length;

      const feedbackReady = failedCharacterizations.length === 0 && Boolean(
        feedbackSnapshot?.closed_loop_ready ||
        workflowProgress?.is_complete ||
        missingCharacterizations.length === 0
      );

      const prepDetail = observation.deposition_sample_id
        ? `样品 ${observation.deposition_sample_id}`
        : observation.sputter_run_id
          ? `Run ${observation.sputter_run_id}`
          : execution.dispatch_payload?.experiment_batch_id
            ? `已派发批次 ${execution.dispatch_payload.experiment_batch_id}`
            : "本轮一经开始即视为制备完成";

      const linkStatusFromBranch = ({ failed, complete }) => {
        if (!prepComplete) {
          return "pending";
        }
        if (failed) {
          return "failed";
        }
        return complete ? "completed" : "current";
      };

      return {
        summary: !prepComplete
          ? "等待制备节点完成后，三个表征节点并行开放"
          : failedCharacterizations.length
            ? `${failedCharacterizations.join(" / ")} 上传失败`
            : feedbackReady
              ? "三项表征反馈已齐套"
              : `并行表征结果已完成 ${characterizationCompleteCount}/${characterizations.length}`,
        hint: !prepComplete
          ? "制备完成后可并行上传表征数据。"
          : failedCharacterizations.length
            ? "重新上传失败的表征数据后继续。"
            : feedbackReady
              ? "本轮制备和表征数据已回写。"
              : `等待 ${missingCharacterizations.join(" / ")} 上传。`,
        gateStatus: feedbackReady ? "open" : "locked",
        gateLabel: feedbackReady ? "表征反馈已齐套" : "表征实验未结束",
        nodes: [
          {
            code: "magnetron_sputtering",
            short: "制备",
            title: "制备",
            status: prepComplete ? "completed" : "current",
            stateLabel: prepComplete ? "已完成" : "进行中",
            componentId: components.magnetron_sputtering?.component_id || "",
            detail: prepDetail,
          },
          ...characterizations.map(({ code, label, title, complete, failed, upload, waitingText, completedText }) => {
            let detail = prepComplete ? `并行表征已开放，${waitingText}` : "制备完成后开放";
            if (complete) {
              const timestamp = upload?.parsed_at || upload?.uploaded_at;
              detail = timestamp ? `已上传 ${this.formatDateTime(timestamp)}` : completedText;
            } else if (failed) {
              detail = this.uploadFailureDetail(upload, label);
            }
            return {
              code,
              short: label,
              title,
              status: failed ? "failed" : complete ? "completed" : "pending",
              stateLabel: failed ? "上传失败" : complete ? "已完成" : prepComplete ? "待上传" : "未开放",
              componentId: components[code]?.component_id || "",
              detail,
            };
          }),
        ],
        links: [
          ...characterizations.map((item) => ({
            key: `start-${item.linkKey}`, lane: "branch",
            x1: 18, y1: 50, x2: 48, y2: item.linkY,
            status: linkStatusFromBranch(item),
          })),
          ...characterizations.map((item) => ({
            key: `${item.linkKey}-gate`, lane: "gate",
            x1: 52, y1: item.linkY, x2: 82, y2: 50,
            status: item.failed ? "failed" : item.complete ? "completed" : "pending",
          })),
        ],
      };
    },

    executionMonitorGateStatus(execution) {
      return this.executionMonitor(execution)?.gateStatus || "locked";
    },

    executionMonitorGateLabel(execution) {
      return this.executionMonitor(execution)?.gateLabel || "表征实验未结束";
    },

    legacyCharacterizationHasResult(code, observation, uploadState) {
      if (uploadState?.uploaded_at || this.normalizedUploadStatus(uploadState) === "parsed") {
        return true;
      }
      if (code === "xrd") {
        return Boolean(observation.xrd_phase);
      }
      return this.instrumentObservationParsed(code, observation);
    },

    executionFlowNodes(execution) {
      return this.executionMonitor(execution)?.nodes || [];
    },

    observationText(execution) {
      const observation = this.executionObservation(execution);
      const uploads = this.executionInstrumentStateMap(execution);
      const segments = [];

      if (observation.deposition_sample_id) {
        segments.push("样品已制备");
      }
      for (const [code, instrument] of legacyCharacterizations) {
        if (this.legacyCharacterizationHasResult(code, observation, uploads[code])) {
          segments.push(instrument.timelineText);
        }
      }
      return segments.join(" | ") || "尚无结构化观测";
    },

    syncAutoRefresh() {
      this.refreshTimer?.stop();
      this.refreshTimer = null;
      if (this.autoRefreshEnabled && !this.isSessionHomeMode && !this.isPlanningMode && !this.isWorkflowBuilderMode && !this.isWorkflowManagementMode && !this.isAssistantSettingsMode) {
        this.refreshTimer = pollWhileVisible(() => {
          if (this.isExecutionDetailMode) {
            void this.refreshExecutionDetail();
          } else if (!this.dashboardRefresh) {
            void this.refreshDashboard();
          }
        }, 12000);
      }
    },

    api: requestJson,

    async refreshDashboard() {
      const request = Symbol();
      this.dashboardRefresh = request;
      try {
        const results = await Promise.allSettled([
          this.api("/api/v1/schedules"),
          this.api("/api/v1/executions?limit=24"),
          this.api("/api/v1/executions?status=awaiting_feedback&limit=12"),
        ]);

        if (this.dashboardRefresh !== request) return;
        const keys = ["schedules", "executions", "pendingExecutions"];
        results.forEach((result, index) => {
          if (result.status === "fulfilled") this[keys[index]] = result.value;
        });
        const failed = results.filter(result => result.status === "rejected");
        if (failed.length) {
          const message = failed.length === results.length ? "同步失败" : "部分数据加载失败";
          const reasons = [...new Set(failed.map(result => result.reason.message))].join("，");
          this.setMessage(`${message}（${reasons}），已保留最近成功的数据。`, "error");
        } else if (this.message?.tone === "error") {
          this.setMessage("数据已同步。");
        }
        if (failed.length === results.length) return;
        this.lastUpdatedAt = new Date();
        if ([...this.executions, ...this.pendingExecutions].some(execution => execution.workflow_runtime || execution.dispatch_payload?.workflow_version_id)) {
          const health = await workflowApi.health().catch(() => null);
          if (this.dashboardRefresh === request) this.workflowHealth = health;
        }
      } catch (error) {
        if (this.dashboardRefresh === request) this.setMessage(error.message, "error");
      } finally {
        if (this.dashboardRefresh === request) this.dashboardRefresh = null;
      }
    },

    async refreshExecutionDetail() {
      const runId = this.detailRunId;
      if (!runId || this.loadingDetailRunId === runId) return;
      const panel = this.$refs?.runContext;
      if (panel && panel.runId === runId) void panel.refresh();
      const epoch = ++this.detailRefreshEpoch;
      const isCurrent = () => this.detailRunId === runId && this.detailRefreshEpoch === epoch;
      this.loadingDetailRunId = runId;
      const key = encodeURIComponent(runId);
      try {
        const [detail, samplePlan, schedules] = await Promise.all([
          this.api(`/api/v1/runs/${key}`),
          this.api(`/api/v1/executions/${key}/sample-plan`).catch(() => null),
          this.api("/api/v1/schedules").catch(() => []),
        ]);
        if (!isCurrent()) return;
        if (detail.execution?.id !== runId) throw new Error("详情与当前运行不匹配");
        if (this.executionDetail?.execution?.id !== runId) this.workflowHealth = null;
        this.executionDetail = detail;
        this.executionSamplePlan = samplePlan;
        this.schedules = schedules;
        this.lastUpdatedAt = new Date();
        if (this.message?.tone === "error") this.setMessage("数据已同步。");
        if (detail.execution?.workflow_runtime || detail.execution?.dispatch_payload?.workflow_version_id) {
          const health = await workflowApi.health().catch(() => null);
          if (isCurrent()) this.workflowHealth = health;
        }
      } catch (error) {
        if (isCurrent()) this.setMessage(error.message, "error");
      } finally {
        if (this.detailRefreshEpoch === epoch) this.loadingDetailRunId = "";
      }
    },

    openExecutionDetail(execution) {
      if (!execution?.id) {
        return;
      }
      const url = new URL(window.location.href);
      url.searchParams.set("run_id", execution.id);
      window.open(url.toString(), "_blank", "noopener,noreferrer");
    },

    async createSchedule() {
      if (this.scheduleCreationPending) return;
      const name = this.scheduleForm.name.trim();
      const target = this.scheduleForm.target.trim();
      const interval = Number(this.scheduleForm.interval);
      if (!name || !target || !Number.isInteger(interval) || interval < 1 || interval > 604800) {
        this.scheduleCreationMessage = { tone: "error", text: "请填写名称、派发目标及 1–604800 秒的整数间隔。" };
        return;
      }

      this.scheduleCreationPending = true;
      this.scheduleCreationMessage = null;
      try {
        const schedule = await this.api("/api/v1/schedules", {
          method: "POST",
          body: JSON.stringify({
            name,
            target,
            base_interval_seconds: interval,
            start_in_seconds: interval,
            retry_delay_seconds: Math.min(30, interval),
          }),
        });
        this.scheduleForm.name = "";
        this.scheduleForm.target = "";
        this.scheduleCreationMessage = {
          tone: "success",
          text: `调度已创建，首次派发计划在 ${this.formatDateTime(schedule.next_run_at)}。`,
        };
        await this.refreshDashboard();
      } catch (error) {
        this.scheduleCreationMessage = { tone: "error", text: error.message };
      } finally {
        this.scheduleCreationPending = false;
      }
    },
  },
};

export default appOptions;
