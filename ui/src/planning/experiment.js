import { Plus, Trash2 } from "lucide-vue-next";
import { planningApi, errorText } from "./api.js";
import Draft from "./draft.js";

function finite(value) {
  if (!Number.isFinite(value)) throw Error("请填写有效的数值。");
  return value;
}

export function experimentRequest({ metric, direction, target, count, dimensions, rows }) {
  const bounds = Object.fromEntries(dimensions.map(({ name, low, high }) => {
    if (!name.trim() || name.includes(",") || finite(low) >= finite(high)) throw Error("请核对参数名称和上下限。");
    return [name.trim(), [low, high]];
  }));
  if (Object.keys(bounds).length !== dimensions.length) throw Error("参数名称不能重复。");
  const observations = rows.map(row => ({
    parameters: Object.fromEntries(dimensions.map((dim, i) => [dim.name.trim(), finite(row.x[i])])),
    value: finite(row.value),
  }));
  return { metric: metric.trim(), direction, target: finite(target), count, bounds, observations };
}

export default {
  components: { Draft, Plus, Trash2 },
  props: { mode: String },
  data() {
    return {
      metric: "hardness_gpa", direction: "max", target: 22, count: 3, result: null, draft: null, saved: null,
      dimensions: [{ name: "temperature", low: 300, high: 600 }, { name: "pressure", low: 0.2, high: 1.2 }],
      rows: this.mode === "demo" ? [
        { x: [320, .3], value: 14.5 }, { x: [400, .55], value: 17.1 },
        { x: [480, .8], value: 19.4 }, { x: [550, 1], value: 18.7 },
      ] : [],
      busy: false, error: "", notice: "", clipboard: "",
    };
  },
  methods: {
    reset() { this.error = this.notice = this.clipboard = ""; this.result = this.saved = null; },
    addDimension() {
      this.reset();
      this.dimensions.push({ name: "", low: "", high: "" });
      for (const row of this.rows) row.x.push("");
    },
    removeDimension(i) {
      this.reset();
      this.dimensions.splice(i, 1);
      for (const row of this.rows) row.x.splice(i, 1);
    },
    async importRecords() {
      if (this.busy || this.mode === "demo") return;
      const names = this.dimensions.map(item => item.name.trim());
      this.reset();
      if (!this.metric.trim() || names.some(name => !name || name.includes(",")) || new Set(names).size !== names.length) {
        this.error = "请先填写指标和不重复的参数名。";
        return;
      }
      this.busy = true;
      try {
        const { observations } = await planningApi.observations(this.metric.trim(), names);
        if (!observations.length) throw Error("未找到匹配的历史观测，请检查指标和参数名。");
        if (this.rows.some(row => row.value !== "" || row.x.some(v => v !== "")) &&
          !window.confirm("将用历史观测替换表中的已有数据，继续吗？")) return;
        this.rows = observations.map(item => ({ x: names.map(key => item.parameters[key]), value: item.value }));
        this.notice = "已导入 " + this.rows.length + " 条历史观测，请核对单位和范围。";
      } catch (error) { this.error = errorText(error); }
      finally { this.busy = false; }
    },
    async run() {
      if (this.busy) return;
      this.reset();
      this.busy = true;
      try { this.result = await planningApi.experiment(experimentRequest(this)); }
      catch (error) { this.error = errorText(error); }
      finally { this.busy = false; }
    },
    async copy(parameters) {
      const text = JSON.stringify(parameters, null, 2);
      try {
        await navigator.clipboard.writeText(text);
        this.notice = "参数已复制。";
        this.clipboard = "";
      } catch {
        this.notice = "浏览器无法自动复制，请选中下方参数复制。";
        this.clipboard = text;
      }
    },
  },
  template: `
    <div class="pc-decision">
      <form class="pc-sheet pc-section pc-stack" @submit.prevent="run" @input="reset">
        <h2>实验目标与观测</h2>
        <p>{{ mode === 'demo' ? '当前为示例数据，可修改参数试算。' : '填写实际观测，或从已完成的节点导入。请确保同一列使用相同单位。' }}</p>
        <fieldset class="pc-stack" :disabled="busy">
          <div class="pc-pair">
            <label>评价指标<input v-model.trim="metric" required maxlength="200" /></label>
            <label>优化方向<select v-model="direction"><option value="max">越高越好</option><option value="min">越低越好</option></select></label>
            <label>目标值<input type="number" step="any" v-model.number="target" required /></label>
            <label>候选数量<input type="number" min="1" max="10" required v-model.number="count" /></label>
          </div>
          <div class="pc-row"><h3>参数范围</h3><button class="pc-link" type="button" :disabled="dimensions.length >= 12" @click="addDimension">添加参数</button></div>
          <div class="pc-fields" v-for="(dim,i) in dimensions" :key="i">
            <label>参数名<input required v-model.trim="dim.name" maxlength="100" /></label>
            <label>下限<input required type="number" step="any" v-model.number="dim.low" /></label>
            <label>上限<input required type="number" step="any" v-model.number="dim.high" /></label>
            <button type="button" class="pc-icon" :disabled="dimensions.length === 1" @click="removeDimension(i)" aria-label="删除参数"><Trash2 :size="15" /></button>
          </div>
          <div class="pc-row"><h3>观测记录（{{ rows.length }}）</h3>
            <button v-if="mode !== 'demo'" class="pc-btn" type="button" @click="importRecords">导入历史观测</button>
          </div>
          <details v-if="mode !== 'demo'"><summary>历史导入如何匹配？</summary>
            <p>默认匹配最近的同一流程、节点和测量路径。指标可填 hardness_gpa、result.metrics.hardness_gpa 或 流程ID/节点ID:result.metrics.hardness_gpa。参数可用 source.power 等运行参数路径。</p>
            <p>只读取同一已完成节点当前尝试中的数值，跳过模拟结果和多样本数组，不跨节点拼接。</p>
          </details>
          <p v-if="!rows.length">暂无观测，可直接生成首轮候选参数。</p>
          <div v-else class="pc-scroll"><table class="pc-observations"><thead><tr>
            <th v-for="(dim,i) in dimensions" :key="i">{{ dim.name }}</th><th>实测值</th><th>操作</th>
          </tr></thead><tbody>
            <tr v-for="(row,i) in rows" :key="i">
              <td v-for="(dim,j) in dimensions" :key="j"><input type="number" step="any" v-model.number="row.x[j]" required :aria-label="dim.name + ' 第 ' + (i+1) + ' 行'" /></td>
              <td><input type="number" step="any" v-model.number="row.value" required :aria-label="'实测值 第 ' + (i+1) + ' 行'" /></td>
              <td><button type="button" class="pc-icon" aria-label="删除观测" @click="reset(); rows.splice(i,1)"><Trash2 :size="15" /></button></td>
            </tr>
          </tbody></table></div>
          <button type="button" class="pc-link" :disabled="rows.length >= 200" @click="reset(); rows.push({ x: dimensions.map(() => ''), value: '' })"><Plus :size="15" />添加观测</button>
          <button class="pc-btn primary">判断结果并推荐下一轮</button>
        </fieldset>
        <p v-if="error" class="pc-error" role="alert">{{ error }}</p>
      </form>
      <section class="pc-sheet pc-section pc-stack" aria-live="polite">
        <h2>下一轮建议</h2>
        <p v-if="!result">按目标值检查实验结果，并在给定范围内推荐候选参数。建议需人工核对，不会自动派发。</p>
        <p v-if="notice" class="pc-note">{{ notice }}</p>
        <textarea v-if="clipboard" readonly :value="clipboard" aria-label="手动复制参数" @focus="$event.target.select()"></textarea>
        <template v-if="result">
          <h3>{{ result.decision }}</h3><p>{{ result.reason }}</p><small>{{ result.method }}</small>
          <p v-if="saved">已更新草稿 <a class="pc-link" :href="'/?view=workflow-builder&workflow_id=' + encodeURIComponent(saved.id)">{{ saved.name }}</a></p>
          <article v-for="(proposal,i) in result.recommendations" :key="i" class="pc-proposal pc-stack">
            <div class="pc-row"><b>候选 {{ i+1 }}</b><span v-if="proposal.estimate != null">预计 {{ proposal.estimate }}</span></div>
            <div class="pc-row" v-for="(value,key) in proposal.parameters" :key="key"><span>{{ key }}</span><b>{{ value }}</b></div>
            <p>{{ proposal.reason }}</p>
            <div class="pc-tools">
              <button class="pc-btn" @click="copy(proposal.parameters)">复制参数</button>
              <button v-if="mode === 'live'" class="pc-btn primary" @click="draft = proposal.parameters">核对并写入草稿</button>
            </div>
          </article>
        </template>
      </section>
      <Draft v-if="draft" :parameters="draft" @close="draft=null" @saved="saved=$event; draft=null" />
    </div>`,
};
