import { Plus, Workflow } from "lucide-vue-next";
import { planningApi, errorText } from "./api.js";
import { statusNames, taskLabel, when } from "./model.js";
import Modal from "./modal.js";

function canRelease(item) {
  return ["terminated", "needs_attention"].includes(item?.status);
}

export default {
  components: { Modal, Plus, Workflow },
  props: { board: Object },
  emits: ["changed"],
  data() {
    return {
      statusNames, edit: null, resource: null, release: null, confirmed: false, reason: "", error: "", busy: false,
      priorCheck: false, priorStopped: false, discovering: false, suggestions: [], search: "",
    };
  },
  computed: {
    live() { return this.board.mode === "live"; },
    occupied() { return Boolean(this.resource?.active.length); },
    matches() {
      const query = this.search.trim().toLowerCase();
      return this.suggestions.filter(item => [item.name, item.gateway_id, item.adapter_id, item.instrument_code,
        item.workflow_name].some(text => text.toLowerCase().includes(query)));
    },
  },
  methods: {
    canRelease, taskLabel, when,
    close() {
      this.resource = this.edit = this.release = null;
      this.discovering = false;
      this.search = "";
      this.resetCheck();
      this.reason = "";
    },
    resetCheck() {
      this.priorCheck = this.priorStopped = false;
      this.confirmed = false;
      this.error = "";
    },
    async discover() {
      if (this.busy || !this.live) return;
      this.close();
      this.busy = this.discovering = true;
      this.suggestions = [];
      try {
        this.suggestions = (await planningApi.deviceSuggestions()).suggestions;
      } catch (error) { this.error = errorText(error); }
      finally { this.busy = false; }
    },
    prefill({ id, name, gateway_id, adapter_id, instrument_code }) {
      this.configure();
      Object.assign(this.edit, { id, name, gateway_id, adapter_id, instrument_code });
    },
    configure(resource = null) {
      this.close();
      this.resource = resource;
      this.edit = {
        id: resource?.id || "", name: resource?.name || "", gateway_id: resource?.gateway_id || "",
        adapter_id: resource?.adapter_id || "", instrument_code: resource?.instrument_code || "",
        managed: resource?.managed ?? false, capacity: resource?.capacity || 1,
        status: resource?.configured_status || "available",
      };
    },
    async submit() {
      if (this.busy || !this.live || !this.confirmed || (this.priorCheck && !this.priorStopped)) return;
      this.busy = true;
      this.error = "";
      try {
        if (this.release) {
          if (!canRelease(this.release) || !this.reason.trim()) return;
          await planningApi.release(this.release.id, this.reason.trim());
          this.$emit("changed", "已释放核实过的设备占用。");
        } else {
          const { id, ...fields } = this.edit;
          await planningApi.resource(id, {
            ...fields, revision: this.board.revision, prior_stopped: this.priorCheck && this.priorStopped,
          });
          this.$emit("changed", "设备配置已保存。");
        }
        this.close();
      } catch (error) {
        this.priorCheck = Boolean(this.edit?.managed && error.status === 409 &&
          typeof error.detail === "string" && error.detail.startsWith("请核实历史指令"));
        this.priorStopped = false;
        this.error = this.priorCheck ? error.detail : errorText(error);
      }
      finally { this.busy = false; }
    },
  },
  template: `
    <section class="pc-sheet pc-section">
      <div class="pc-row">
        <div><h2>设备资源</h2><p>{{ live ? '启用托管后，匹配的设备任务将按可用并发位排队。' : '切换到实时队列可登记和配置设备。' }}</p></div>
        <div class="pc-tools" v-if="live">
          <button class="pc-btn" @click="discover"><Workflow :size="16" />从流程登记</button>
          <button class="pc-btn primary" @click="configure()"><Plus :size="16" />新增设备</button>
        </div>
      </div>
      <p v-if="!board.resources.length" class="pc-empty">此数据来源暂无设备。</p>
      <article class="pc-resource" v-for="item in board.resources" :key="item.id">
        <div>
          <h3>{{ item.name }}</h3>
          <small>网关 {{ item.gateway_id }} / 适配器 {{ item.adapter_id }}</small>
          <small v-if="item.instrument_code">仪器 {{ item.instrument_code }}</small>
        </div>
        <div>
          <b><i class="pc-dot" :class="item.status"></i>{{ statusNames[item.status] }}</b>
          <small>{{ item.managed ? '已托管' : '仅展示' }} · {{ item.capacity }} 个并发位</small>
        </div>
        <div class="pc-stack">
          <small v-for="(offset, i) in item.available" :key="i">
            {{ i+1 }} 号位 · {{ ['maintenance','offline','uncertain'].includes(item.status) ? statusNames[item.status] : offset == null ? '等待回执' : offset ? '预计 ' + when(board.anchor, offset) + ' 可用' : item.managed ? '可立即使用' : '未托管' }}
          </small>
          <div v-for="job in item.active" :key="job.id">
            {{ taskLabel(job) }}
            <button class="pc-link" v-if="live && canRelease(job)" @click="close(); resource=item; release=job">核实并释放</button>
          </div>
        </div>
        <button v-if="live" class="pc-btn" @click="configure(item)">配置</button>
      </article>
      <Modal v-if="discovering" heading="从流程登记" :busy="busy" @close="close">
        <div class="pc-stack">
          <p>从最近 50 个已保存的流程草稿中查找未登记的设备，最多显示 100 台。选择后可核对配置，默认不启用托管。</p>
          <p v-if="busy" role="status">正在读取流程…</p>
          <p v-else-if="error" class="pc-error" role="alert">{{ error }}</p>
          <p v-else-if="!suggestions.length">暂时没有可登记的设备。请先保存流程中的设备节点，或手动新增设备。</p>
          <template v-else>
            <input v-model="search" type="search" aria-label="搜索候选设备" placeholder="设备名、流程、网关或仪器代码" />
            <p v-if="!matches.length">没有匹配的设备。</p>
            <div v-for="item in matches" :key="item.id" class="pc-row pc-suggestion">
              <div><b>{{ item.name }}</b> · {{ item.workflow_name }}
                <small>{{ item.gateway_id }} / {{ item.adapter_id }} / {{ item.instrument_code }}</small>
              </div>
              <button class="pc-btn" @click="prefill(item)">填入配置</button>
            </div>
          </template>
        </div>
      </Modal>
      <Modal v-if="edit || release" :heading="release ? '人工核实设备占用' : resource ? '配置设备' : '新增设备'" :busy="busy" @close="close">
        <form class="pc-stack" @submit.prevent="submit">
          <template v-if="edit">
            <fieldset class="pc-stack" :disabled="busy" @input="resetCheck">
            <div class="pc-pair">
              <label>设备标识<input v-model.trim="edit.id" required :disabled="!!resource" maxlength="64" pattern="[a-z0-9][a-z0-9_\\-]*" placeholder="xrd-01" /></label>
              <label>设备名称<input v-model.trim="edit.name" required maxlength="120" placeholder="XRD 衍射仪" /></label>
              <label>网关标识<input v-model.trim="edit.gateway_id" required :disabled="!!resource" maxlength="64" pattern="[a-z0-9][a-z0-9_\\-]*" /></label>
              <label>适配器标识<input v-model.trim="edit.adapter_id" required :disabled="!!resource" maxlength="64" pattern="[a-z0-9][a-z0-9_\\-]*" /></label>
            </div>
            <label>仪器代码<input v-model.trim="edit.instrument_code" :disabled="!!resource" maxlength="64" pattern="[a-z0-9][a-z0-9_\\-]*" placeholder="可选，如 xrd 或 eds" /></label>
            <small>标识与代码请用小写字母或数字开头，可含短横线和下划线，保存后不可更改。仪器代码留空匹配该网关与适配器下的全部仪器。</small>
            <div class="pc-pair">
              <label>并发位<input required type="number" min="1" max="16" :disabled="occupied" v-model.number="edit.capacity" /></label>
              <label>配置状态<select v-model="edit.status"><option value="available">可用</option><option value="maintenance">维护</option><option value="offline">离线</option></select></label>
            </div>
            <label class="pc-check"><input type="checkbox" v-model="edit.managed" :disabled="occupied && resource.managed" />启用托管，控制匹配任务的排队与派发</label>
            </fieldset>
            <p v-if="occupied" class="pc-warning">设备仍有任务，暂不能更改容量或停用托管。</p>
            <label class="pc-check"><input type="checkbox" v-model="confirmed" />已核对设备身份、并发能力和托管范围</label>
          </template>
          <template v-if="release">
            <p class="pc-warning">{{ resource.name }} 的任务「{{ taskLabel(release) }}」占用尚未确认。释放后可能派发下一项任务，请先在设备端确认已停止。</p>
            <small v-if="release.run_id">运行 {{ release.run_id }} · {{ release.slot }} 号位</small>
            <label>核实记录<input required v-model.trim="reason" maxlength="300" placeholder="填写核实方式和结果" /></label>
            <label class="pc-check"><input type="checkbox" v-model="confirmed" />已在设备端核实该任务已停止，且没有待执行指令，可以释放占用</label>
          </template>
          <p v-if="error" class="pc-error" role="alert">{{ error }}</p>
          <label v-if="priorCheck" class="pc-check"><input type="checkbox" v-model="priorStopped" />已在现场确认历史指令全部结束，设备已停止且无待执行命令</label>
          <button class="pc-btn primary" :disabled="!confirmed || busy || (release && !reason) || (priorCheck && !priorStopped)">{{ release ? '确认释放占用' : '保存设备配置' }}</button>
        </form>
      </Modal>
    </section>`,
};
