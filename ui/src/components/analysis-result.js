import { buildAnalysisPlot, displayAnalysisValue, visualizationError, VISUALIZATION_LABELS } from "../analysis-visualization.js";

export default {
  name: "AnalysisResult",
  props: { result: Object, status: String },
  computed: {
    views() {
      return (Array.isArray(this.result?.visualizations) ? this.result.visualizations : []).map(view => ({ ...view, error: visualizationError(view), plot: buildAnalysisPlot(view) }));
    },
    emptyMessage() {
      if (["failed", "needs_attention"].includes(this.status)) return "分析未完成，请查看节点错误信息。";
      if (["cancelled", "cancel_requested"].includes(this.status)) return "分析已取消，暂无结果。";
      if (this.status === "completed") return "未返回分析结果，可查看原始输出。";
      return "等待分析完成后展示结论与可视化。";
    },
  },
  methods: {
    display: displayAnalysisValue,
    label(type) { return VISUALIZATION_LABELS[type] || "可视化"; },
    tickLabel(value) { const text = String(value); return text.length > 12 ? text.slice(0, 11) + "…" : text; },
  },
  template: `<section class="analysis-result" aria-label="推理分析结果">
    <h3>推理分析</h3>
    <p v-if="!result" class="analysis-empty" role="status">{{emptyMessage}}</p>
    <template v-else>
      <p v-if="result.summary" class="analysis-summary">{{result.summary}}</p>
      <p v-if="!views.length" class="analysis-empty">本次分析未返回可视化，可查看分析结论和原始输出。</p>
      <div class="analysis-views">
        <article v-for="(view,index) in views" :key="index" class="analysis-view" :data-visualization="view.type">
          <header class="analysis-view-heading"><h4>{{view.title || label(view.type)}}</h4><span>{{label(view.type)}}</span></header>
          <p v-if="view.error" class="wf-error" role="status">{{view.error}}</p>
          <strong v-else-if="view.type === 'metric'" class="analysis-metric">{{display(view.data)}}</strong>
          <div v-else-if="view.type === 'table'" class="analysis-table-wrap" tabindex="0" :aria-label="view.title + ' 数据表'">
            <table class="analysis-table"><caption class="analysis-sr-only">{{view.title}}</caption><thead><tr><th v-for="column in view.columns" :key="column" scope="col">{{column}}</th></tr></thead><tbody><tr v-for="(row,rowIndex) in view.data" :key="rowIndex"><td v-for="column in view.columns" :key="column">{{display(row[column])}}</td></tr></tbody></table>
          </div>
          <template v-else-if="view.plot">
            <p v-if="!view.plot.hasValues" class="analysis-empty">所选字段均为空值，暂无可绘制的数值。</p>
            <div class="analysis-chart-wrap" tabindex="0" :aria-label="view.title + ' 图表，可横向滚动'"><svg class="analysis-chart" :viewBox="'0 0 ' + view.plot.width + ' ' + view.plot.height" role="img" :aria-label="view.title + '，横轴 ' + view.x + '，纵轴 ' + view.y.join('、')">
              <title>{{view.title}}</title><desc>{{view.data.length}} 条数据，横轴 {{view.x}}，纵轴 {{view.y.join('、')}}。展开下方数据表可查看各项数值。</desc>
              <g v-for="tick in view.plot.yTicks" :key="tick.value" class="analysis-axis"><line :x1="view.plot.left" :x2="view.plot.right" :y1="tick.position" :y2="tick.position" /><text :x="view.plot.left - 8" :y="tick.position + 4" text-anchor="end">{{tick.label}}</text></g>
              <g v-for="tick in view.plot.xTicks" :key="tick.value" class="analysis-axis"><text :x="tick.position" :y="view.plot.bottom + 22" text-anchor="middle"><title>{{tick.label}}</title>{{tickLabel(tick.label)}}</text></g>
              <text class="analysis-axis-label" :x="(view.plot.left + view.plot.right)/2" :y="view.plot.height - 8" text-anchor="middle">{{view.x}}</text>
              <g v-for="series in view.plot.series" :key="series.key" :fill="series.color">
                <path v-if="series.path" :d="series.path" fill="none" :stroke="series.color" stroke-width="2" />
                <rect v-for="(bar,i) in series.bars" :key="'bar-'+i" :x="bar.x" :y="bar.y" :width="bar.width" :height="bar.height"><title>{{bar.label}}</title></rect>
                <template v-if="view.type !== 'bar'"><circle v-for="(point,i) in series.points" :key="i" :cx="point.x" :cy="point.y" :r="view.type === 'scatter' ? 4 : 2.5"><title>{{point.label}}</title></circle></template>
              </g>
            </svg></div>
            <ul class="analysis-legend" aria-label="数据系列"><li v-for="series in view.plot.series" :key="series.key"><i :style="{backgroundColor:series.color}" aria-hidden="true"></i>{{series.key}}</li></ul>
            <details class="analysis-data"><summary>查看图表数据（{{view.data.length}} 条）</summary><div class="analysis-table-wrap" tabindex="0" :aria-label="view.title + ' 原始数据'"><table class="analysis-table"><thead><tr><th scope="col">{{view.x}}</th><th v-for="field in view.y" :key="field" scope="col">{{field}}</th></tr></thead><tbody><tr v-for="(row,rowIndex) in view.data" :key="rowIndex"><td>{{display(row[view.x])}}</td><td v-for="field in view.y" :key="field">{{display(row[field])}}</td></tr></tbody></table></div></details>
          </template>
          <p v-if="view.source" class="analysis-source">数据来源：{{view.source}}</p>
        </article>
      </div>
    </template>
  </section>`,
};
