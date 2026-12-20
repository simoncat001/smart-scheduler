import { workflowApi } from "../workflow-api.js";

const stateNames = {active:"有效", archived:"已归档", expired:"已过期", refuted:"已反驳", invalid:"完整性异常"};
const actionNames = {remember:"新增", revise:"编辑", archive:"归档", activate:"恢复", expire:"立即过期", set_expiry:"设置到期时间", refute:"反驳"};
const canRestore = new Set(["archived", "expired", "refuted"]);

export default {
  name: "AssistantMemoryRecord",
  props: {
    scope: {type:String, required:true}, memory: {type:Object, required:true}, disabled:Boolean,
    execute: {type:Function, required:true}, reload: {type:Function, required:true},
  },
  emits: ["updated", "forgotten"],
  data() {
    return {form:"", baseRevision:null, text:"", expiry:"", inspection:"", audit:[], detail:"", nextOffset:null,
      error:"", active:true, now:Date.now(), timer:null, stateNames, actionNames};
  },
  computed: {
    revision() { return this.memory.revision || 1; },
    state() {
      const state = this.memory.lifecycle || "active";
      return state === "active" && Date.parse(this.memory.expires_at) <= this.now ? "expired" : state;
    },
    editable() { return this.state === "active" || canRestore.has(this.state); },
    restorable() { return canRestore.has(this.state); },
    staleForm() { return this.form && this.baseRevision !== this.revision; },
    futureExpiry() { return Date.parse(this.expiry) > this.now; },
    evidenceAvailable() { return this.state === "active" && Boolean(this.memory.detail_ref); },
  },
  watch: {
    memory() {
      this.clearInspection();
      this.trackExpiry();
    },
  },
  mounted() { this.trackExpiry(); },
  beforeUnmount() { this.active = false; clearTimeout(this.timer); },
  methods: {
    trackExpiry() {
      clearTimeout(this.timer);
      this.now = Date.now();
      const delay = Date.parse(this.memory.expires_at) - this.now;
      if (this.memory.lifecycle === "active" && delay > 0) {
        this.timer = setTimeout(() => this.trackExpiry(), Math.min(delay, 2147483647));
      }
    },
    time(value) {
      if (!value) return "—";
      const date = new Date(value);
      return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString("zh-CN", {hour12:false});
    },
    clearInspection() { this.inspection = ""; this.audit = []; this.detail = ""; this.nextOffset = null; },
    startForm(form) {
      if (this.disabled || !this.editable || (form === "expiry" && this.state !== "active")) return;
      if (form !== this.form || !this.staleForm) {
        this.text = this.memory.text;
        this.expiry = "";
      }
      this.form = form;
      this.baseRevision = this.revision;
      this.error = "";
    },
    run(task) {
      if (this.disabled) return;
      const {scope, revision} = this, id = this.memory.id;
      const sameRow = () => this.active && this.scope === scope && this.memory.id === id;
      return this.execute(async () => {
        this.error = "";
        try { await task(() => sameRow() && this.revision === revision); }
        catch (error) {
          if (!sameRow()) return;
          if ([404,409].includes(error.status)) {
            this.clearInspection();
            this.error = error.message + "。请核对刷新后的备注再操作。";
            await this.reload();
          } else { this.error = error.message; }
        }
      });
    },
    async saveForm() {
      this.now = Date.now();
      if (!this.form || this.staleForm || !this.editable) return;
      const id = this.memory.id, revision = this.baseRevision, text = this.text.trim();
      const editing = this.form === "edit";
      if (editing && (!text || text === this.memory.text)) return;
      if (!editing && (this.state !== "active" || !this.futureExpiry)) return;
      const expiry = editing ? null : new Date(this.expiry).toISOString();
      return this.run(async current => {
        const result = editing ? await workflowApi.reviseMemory(this.scope, id, text, revision)
          : await workflowApi.changeMemoryLifecycle(this.scope, id, "set_expiry", revision, expiry);
        if (current()) { this.form = ""; this.$emit("updated", result); }
      });
    },
    changeState(action) {
      this.now = Date.now();
      const permitted = action === "activate" ? this.restorable : this.state === "active" && ["archive","expire","refute"].includes(action);
      if (this.disabled || !permitted || !window.confirm(actionNames[action] + "备注「" + this.memory.text.slice(0, 48) + "」？")) return;
      return this.run(async current => {
        const memory = await workflowApi.changeMemoryLifecycle(this.scope, this.memory.id, action, this.revision);
        if (current()) { this.form = ""; this.$emit("updated", memory); }
      });
    },
    forget() {
      if (this.disabled || !window.confirm("永久忘记整条备注「" + this.memory.text.slice(0, 48) + "」及其全部修订历史？")) return;
      const id = this.memory.id;
      return this.run(async () => {
        await workflowApi.forget(this.scope, id);
        if (this.active) this.$emit("forgotten", id);
      });
    },
    showAudit() {
      return this.run(async current => {
        const result = await workflowApi.memoryAudit(this.scope, this.memory.id);
        if (current()) { this.clearInspection(); this.inspection = "audit"; this.audit = result.revisions; }
      });
    },
    showDetail(append = false) {
      if (!this.evidenceAvailable || (append && this.nextOffset === null)) return;
      const {id, detail_ref:ref} = this.memory;
      const offset = append ? this.nextOffset : 0;
      return this.run(async current => {
        const page = await workflowApi.memoryDetail(this.scope, ref, offset, 800);
        if (!current() || !this.evidenceAvailable || this.memory.detail_ref !== ref) return;
        if (page.memory_ref !== id || page.detail_ref !== ref || page.revision !== this.revision ||
            page.offset !== offset || typeof page.text !== "string" ||
            (page.next_offset !== null && (!Number.isInteger(page.next_offset) || page.next_offset <= offset))) {
          throw Error("证据页与所选备注的修订不匹配。");
        }
        this.inspection = "detail";
        this.detail = append ? this.detail + page.text : page.text;
        this.nextOffset = page.next_offset;
      });
    },
  },
  template: `
    <article class="assistant-memory-record">
      <p class="assistant-answer">{{memory.text}}</p>
      <div class="assistant-memory-meta"><strong>{{stateNames[state] || state}}</strong><span>修订 {{revision}}</span>
        <span v-if="memory.expires_at">到期 {{time(memory.expires_at)}}</span>
      </div>
      <div class="assistant-controls">
        <button v-if="editable" type="button" class="assistant-link" :disabled="disabled" @click="startForm('edit')">编辑</button>
        <template v-if="state === 'active'">
          <button type="button" class="assistant-link" :disabled="disabled" @click="changeState('archive')">归档</button>
          <button type="button" class="assistant-link" :disabled="disabled" @click="startForm('expiry')">设置到期时间</button>
          <button type="button" class="assistant-link" :disabled="disabled" @click="changeState('expire')">立即过期</button>
          <button type="button" class="assistant-link" :disabled="disabled" @click="changeState('refute')">反驳</button>
        </template>
        <button v-if="restorable" type="button" class="assistant-link" :disabled="disabled" @click="changeState('activate')">恢复</button>
        <button type="button" class="assistant-link" :disabled="disabled" @click="showAudit">审计记录</button>
        <button v-if="evidenceAvailable" type="button" class="assistant-link" :disabled="disabled" @click="showDetail(false)">证据详情</button>
        <button type="button" class="assistant-link" :disabled="disabled" @click="forget">忘记</button>
      </div>
      <form v-if="form" @submit.prevent="saveForm">
        <label v-if="form === 'edit'" class="wf-field">备注内容<textarea v-model="text" maxlength="1000" :disabled="disabled" required></textarea></label>
        <label v-else class="wf-field">到期时间（本地时间）<input v-model="expiry" type="datetime-local" :disabled="disabled" required></label>
        <button v-if="staleForm" type="button" class="wf-command" :disabled="disabled" @click="startForm(form)">使用当前修订继续</button>
        <button v-else type="submit" class="wf-command" :disabled="disabled || (form === 'edit' ? !text.trim() || text.trim() === memory.text : !futureExpiry || state !== 'active')">{{form === 'edit' ? '保存修改' : '保存到期时间'}}</button>
        <button type="button" class="assistant-link" :disabled="disabled" @click="form=''">取消</button>
      </form>
      <p v-if="error" class="wf-error" role="alert">{{error}}</p>
      <section v-if="inspection === 'audit'"><h4>审计记录</h4>
        <ol><li v-for="row in audit" :key="row.revision">
          修订 {{row.revision}} · {{actionNames[row.action] || row.action}} · {{stateNames[row.lifecycle] || row.lifecycle}} · {{time(row.recorded_at)}}
          <div v-if="row.expires_at">到期 {{time(row.expires_at)}}</div><code v-if="row.checksum">SHA-256 {{row.checksum}}</code>
        </li></ol>
      </section>
      <section v-if="inspection === 'detail' && evidenceAvailable"><h4>证据详情</h4>
        <code>{{memory.detail_ref}}</code><p class="assistant-answer">{{detail}}</p>
        <button v-if="nextOffset !== null" type="button" class="wf-command" :disabled="disabled" @click="showDetail(true)">加载下一页</button>
      </section>
    </article>`,
};
