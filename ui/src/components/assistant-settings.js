import { workflowApi } from "../workflow-api.js";

export default {
  name: "AssistantSettings",
  data() {
    return {
      settings: null, baseUrl: "", modelName: "", apiKey: "", databaseUrl: "",
      loading: true, saving: false, message: "", error: "", active: true,
    };
  },
  computed: {
    changes() {
      if (!this.settings?.editable) return {};
      const edits = {};
      const base = this.baseUrl.trim(), model = this.modelName.trim();
      if (base && base !== this.settings.base_url) edits.base_url = base;
      if (model && model !== this.settings.model) edits.model = model;
      if (this.apiKey.trim()) edits.api_key = this.apiKey.trim();
      if (this.databaseUrl.trim()) edits.database_url = this.databaseUrl.trim();
      return edits;
    },
  },
  mounted() { this.load(); },
  beforeUnmount() { this.active = false; this.apiKey = ""; this.databaseUrl = ""; },
  methods: {
    displaySettings(data) {
      this.settings = {
        editable: data.editable === true, base_url: data.base_url || "", model: data.model || "",
        api_key_configured: Boolean(data.api_key_configured), database_configured: Boolean(data.database_configured),
        database_backend: data.database_backend, backend_database_backend: data.backend_database_backend,
      };
      this.baseUrl = this.settings.base_url;
      this.modelName = this.settings.model;
      this.apiKey = "";
      this.databaseUrl = "";
    },
    async load() {
      this.loading = true;
      this.error = "";
      try {
        const data = await workflowApi.assistantSettings();
        if (this.active) this.displaySettings(data);
      } catch {
        if (this.active) this.error = "读取助手配置失败，请检查平台服务后重试。";
      } finally {
        if (this.active) this.loading = false;
      }
    },
    async save() {
      if (!this.settings?.editable || this.saving || !Object.keys(this.changes).length) return;
      this.message = ""; this.error = ""; this.saving = true;
      try {
        const data = await workflowApi.updateAssistantSettings(this.changes);
        if (!this.active) return;
        this.apiKey = ""; this.databaseUrl = "";
        if (data) this.displaySettings(data);
        else await this.load();
        if (this.active) this.message = "配置已保存。";
      } catch (error) {
        if (!this.active) return;
        if (error.status === 403) {
          this.settings.editable = false;
          this.apiKey = ""; this.databaseUrl = "";
          this.error = "请在平台服务器本机打开配置页后保存。";
        } else if ([400, 413, 422].includes(error.status)) {
          this.error = "配置格式有误，请检查所填的接口地址、模型名称和 PostgreSQL 连接串。";
        } else {
          this.error = "保存失败，请检查平台服务及数据库配置后重试。";
        }
      } finally {
        if (this.active) this.saving = false;
      }
    },
    dialect(value) {
      return {postgresql: "PostgreSQL", sqlite: "SQLite", mysql: "MySQL"}[value] || value || "未指定";
    },
  },
  template: `
    <main class="shell execution-detail-shell assistant-settings">
      <nav aria-label="页面导航"><a class="assistant-settings-link" href="/?view=workflows">返回流程列表</a></nav>
      <section class="panel" aria-labelledby="settings-title">
        <h1 id="settings-title">助手配置</h1>
        <p v-if="loading" role="status">正在读取配置…</p>
        <p v-if="error" role="alert" class="wf-error">{{error}}</p>
        <button v-if="!settings && !loading" type="button" class="wf-command" @click="load">重新读取</button>
        <p v-if="settings && !settings.editable">当前为只读视图，请在平台服务器本机打开此页修改配置。</p>
        <form v-if="settings && (settings.editable || settings.backend_database_backend)" @submit.prevent="save">
          <fieldset :disabled="!settings.editable || saving">
            <legend>模型服务</legend>
            <label class="wf-field">模型接口地址<input v-model="baseUrl" type="url" placeholder="https://…/v1" maxlength="2048" spellcheck="false" autocomplete="off"></label>
            <label class="wf-field">模型名称<input v-model="modelName" maxlength="256" spellcheck="false" autocomplete="off"></label>
            <label class="wf-field">API 密钥（可选）
              <input v-model="apiKey" type="password" maxlength="4096" autocomplete="new-password" :placeholder="settings.api_key_configured ? '已配置，留空保留当前密钥' : '尚未配置'">
            </label>
          </fieldset>
          <fieldset :disabled="!settings.editable || saving">
            <legend>PostgreSQL 目标库</legend>
            <p>当前调度库使用 {{ dialect(settings.backend_database_backend) }}。保存目标库后，助手可立即使用该连接。现有调度数据由管理员迁移并切换。</p>
            <label class="wf-field">PostgreSQL 连接串
              <input v-model="databaseUrl" type="password" maxlength="4096" autocomplete="new-password" :placeholder="settings.database_configured ? '已配置，留空保留当前连接' : 'postgresql://用户名:密码@主机:端口/库名'">
            </label>
            <p>当前助手数据库：{{ settings.database_configured ? dialect(settings.database_backend) : '尚未配置' }}</p>
          </fieldset>
          <button v-if="settings.editable" class="wf-command wf-primary" :disabled="saving || !Object.keys(changes).length">{{saving ? '正在保存…' : '保存配置'}}</button>
          <p v-if="message" role="status">{{message}}</p>
        </form>
      </section>
    </main>`,
};
