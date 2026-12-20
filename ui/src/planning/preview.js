import { planningApi, errorText } from "./api.js";
import { canApply, DAY, displayBoard, fixedDeadlines, mergeOverrides, simulationRequest, survivingEdits } from "./model.js";

export function initialPreview() {
  return {
    mode: "live", horizon: DAY, board: null, selected: "", compare: true, version: 0, current: true,
    strategy: "balanced", history: [], choices: [], pending: [], stale: "", probeBusy: false, probeError: false,
    validUntil: null, serverOffset: 0,
    prompt: "", promptHint: "", model: false, overrides: [], extra: [], modal: "", busy: false, error: "", notice: "", confirmed: false,
  };
}

export const previewComputed = {
  showingCurrent() { return Boolean(this.current && this.board?.current); },
  display() { return displayBoard(this.board, this.showingCurrent); },
  comparing() { return this.compare && !this.showingCurrent; },
  tasks() { return new Map((this.display?.tasks || []).map(task => [task.id, task])); },
  task() { return this.tasks.get(this.selected); },
  inserted() { return this.extra.some(item => item.id === this.selected); },
  trialOverrides() { return mergeOverrides(this.overrides, this.pending); },
  applicable() {
    return !this.showingCurrent && !this.stale && !this.pending.length && this.modal !== "choose" && canApply(this.board, this.extra);
  },
  previewing() { return Boolean(this.board?.intent || this.board?.token || this.overrides.length || this.extra.length); },
};

// Only store inputs. Undo and refresh re-evaluate the queue and never restore a token or call a model.
export const previewMethods = {
  editTask(change) {
    this.pending = this.pending.filter(item => item.id !== change.id);
    if (Object.keys(change).length > 1) this.pending.push(change);
  },
  clearInputs() {
    this.pending = [];
    this.error = this.promptHint = "";
    this.version++;
  },
  snapshot() {
    return { overrides: this.overrides, extra: this.extra, selected: this.selected,
      strategy: this.strategy, previewing: this.previewing };
  },
  showQueue(value, selected = this.selected) {
    this.current = Boolean(value && this.board?.current);
    this.selected = this.tasks.has(selected) ? selected
      : this.display.plan.entries[0]?.id || this.display.tasks[0]?.id || "";
  },
  syncClock(now) {
    const server = Date.parse(now);
    if (!Number.isFinite(server)) return;
    this.serverOffset = server - Date.now();
    this.validUntil = this.board.expires_at ? Date.parse(this.board.expires_at) - this.serverOffset : null;
  },
  setBoard(board, selected = "", current = true) {
    if (board.mode !== this.mode) throw Error("返回的排程与当前数据来源不一致，请重新读取。");
    this.board = board;
    this.clearInputs();
    this.choices = [];
    this.stale = "";
    this.probeError = false;
    this.confirmed = false;
    this.syncClock(board.anchor);
    this.showQueue(current, selected);
  },
  invalidate(reason) {
    this.stale = reason;
    this.confirmed = false;
    if (this.board) this.board.token = null;
    if (["apply", "compare", "choose"].includes(this.modal)) this.modal = "";
  },
  async checkRevision() {
    if (this.board?.mode !== "live" || this.busy || this.probeBusy || this.stale || globalThis.document?.hidden) return;
    if (this.validUntil && Date.now() >= this.validUntil) return this.invalidate("预览已过期。");
    const version = this.version;
    this.probeBusy = true;
    try {
      const state = await planningApi.revision();
      if (this.version !== version || this.busy) return;
      this.probeError = false;
      this.syncClock(state.now);
      const elapsed = (Date.parse(state.now) - Date.parse(this.board.anchor)) / 60_000;
      if (state.revision !== this.board.revision) this.invalidate("实时队列或设备状态已变化。");
      else if (state.now && Date.parse(state.now) >= Date.parse(this.board.expires_at)) this.invalidate("预览已过期。");
      else if (this.board.resources.some(d => d.managed && d.status === "busy" &&
        d.available.some(t => t > 0 && elapsed >= t))) this.invalidate("设备已到预计可用时间，尚未收到结束回执。");
    } catch {
      if (this.version === version) this.probeError = true;
    } finally { this.probeBusy = false; }
  },
  async load(mode = this.mode, horizon = this.horizon, selected = "") {
    if (this.busy) return;
    this.busy = true;
    this.notice = this.error = "";
    try {
      const board = await planningApi.board(mode, horizon);
      if (board.mode !== mode) throw Error("数据来源不一致，请重新读取。");
      this.mode = mode;
      this.horizon = horizon;
      this.prompt = this.modal = "";
      this.model = false;
      this.overrides = [];
      this.extra = [];
      this.strategy = "balanced";
      this.history = [];
      this.setBoard(board, selected);
    } catch (error) {
      this.error = errorText(error);
    } finally { this.busy = false; }
  },
  refresh() {
    if (!this.previewing && !this.pending.length) return this.load(this.mode, this.horizon, this.selected);
    return this.simulate({ rebase: true, record: false });
  },
  resizeWindow(horizon) {
    if (horizon === this.horizon) return;
    return this.previewing || this.pending.length ? this.simulate({ horizon, record: !!this.pending.length, rebase: Boolean(this.stale) })
      : this.load(this.mode, horizon, this.selected);
  },
  async simulate({ overrides = this.trialOverrides, extra = this.extra, prompt = "", selected = this.selected,
    strategy = this.strategy, horizon = this.horizon, rebase = false, record = true, scopeId = "" } = {}) {
    if (this.busy || !this.board) return false;
    const invalid = overrides.find(row => ("priority" in row &&
      (!Number.isInteger(row.priority) || row.priority < 1 || row.priority > 10)) || ("duration" in row &&
      (!Number.isInteger(row.duration) || row.duration < 1 || row.duration > 525600)));
    if (invalid) {
      this.showQueue(false, invalid.id);
      this.error = "请检查任务优先级（1–10）和耗时（1–525600 分钟），均需填写整数。";
      return false;
    }
    this.busy = true;
    this.notice = this.error = "";
    try {
      const source = rebase ? await planningApi.board(this.mode, horizon) : this.board;
      if (source.mode !== this.mode) throw Error("数据来源不一致，请重新读取。");
      const edits = rebase ? survivingEdits(source, { overrides, extra }) : { overrides, extra };
      const request = simulationRequest(source, horizon, { ...edits, strategy, prompt, model: this.model });
      if (scopeId) request.scope_id = scopeId;
      const result = await planningApi.simulate(request);
      if (prompt && result.intent?.choices?.length) {
        this.choices = result.tasks.filter(t => result.intent.choices.includes(t.id));
        this.modal = "choose";
        return false;
      }
      if (prompt && !result.intent?.overrides?.length) {
        this.board.token = null;
        this.promptHint = result.intent?.summary || "请写明任务名称和调整要求。";
        this.modal = "";
        return false;
      }
      const previous = this.snapshot();
      this.setBoard(result, selected, false);
      if (rebase) this.history = [];
      else if (record) this.history = [...this.history.slice(-19), previous];
      this.strategy = strategy;
      this.horizon = horizon;
      this.overrides = fixedDeadlines(edits.overrides, result);
      this.extra = edits.extra;
      if (prompt) this.prompt = "";
      this.modal = "";
      this.notice = prompt && result.intent?.summary
        ? (result.intent.source === "model" ? "模型建议 · " : "规则建议 · ") + result.intent.summary
        : rebase ? "已按最新队列重新试排，请核对后再应用。" : "已更新排程预览。";
      if (edits.dropped) this.notice += " 有 " + edits.dropped + " 项任务已离队或设备不可用，未保留其调整。";
      return true;
    } catch (error) {
      if (error.status === 409) this.invalidate("排程依据已变化。");
      else if (this.board) this.board.token = null;
      this.error = errorText(error);
      return false;
    } finally { this.busy = false; }
  },
  async undo() {
    const previous = this.history.at(-1);
    if (this.busy || !previous || this.stale) return;
    if (!previous.previewing) return this.load(this.mode, this.horizon, previous.selected);
    if (await this.simulate({ ...previous, record: false })) this.history.pop();
  },
  adjust(change) {
    return this.simulate({ overrides: mergeOverrides(this.trialOverrides || this.overrides, Array.isArray(change) ? change : [change]) });
  },
  insert(task) { return this.simulate({ extra: [...this.extra, task], selected: task.id }); },
  removeInsert(id) {
    return this.simulate({ extra: this.extra.filter(t => t.id !== id), overrides: this.trialOverrides.filter(t => t.id !== id) });
  },
  async apply() {
    if (this.busy || !this.confirmed || !this.applicable || this.modal !== "apply") return;
    if (this.validUntil && Date.now() >= this.validUntil) return this.invalidate("预览已过期。");
    this.error = "";
    this.busy = true;
    try {
      await planningApi.apply(this.board.token);
      this.invalidate("排程已保存，请读取最新队列。");
    } catch (error) {
      this.error = errorText(error);
      this.invalidate("请核对最新队列后重新试排。");
      return;
    } finally {
      this.busy = false;
      this.modal = "";
      this.confirmed = false;
    }
    await this.load();
    this.notice = "排程已保存。已托管任务按新顺序等待调度。";
  },
  async changed(message) {
    await this.refresh();
    this.notice = message + (this.notice || "");
  },
};
