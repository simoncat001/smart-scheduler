import { scaleLinear, scalePoint, scaleBand, line } from "d3";

export const VISUALIZATION_LABELS = { line: "折线图", bar: "柱状图", scatter: "散点图", table: "数据表", metric: "指标" };
const numeric = value => typeof value === "number" && Number.isFinite(value);
const scalar = value => typeof value === "string" || typeof value === "boolean" || numeric(value);
const record = value => value && typeof value === "object" && !Array.isArray(value);

export function displayAnalysisValue(value) {
  if (value === null || value === undefined) return "—";
  return typeof value === "object" ? JSON.stringify(value) : String(value);
}

export function visualizationError(view) {
  if (!record(view) || !Object.hasOwn(VISUALIZATION_LABELS, view.type)) return "暂不支持此可视化类型，可查看原始输出。";
  if (view.type === "metric") return scalar(view.data) ? "" : "指标缺少可显示的数值或文字。";
  if (!Array.isArray(view.data) || !view.data.length || !view.data.every(record)) return "没有可显示的数据记录。";
  if (view.type === "table") {
    return Array.isArray(view.columns) && view.columns.length && view.columns.every(key => typeof key === "string") ? "" : "表格缺少显示字段。";
  }
  if (typeof view.x !== "string" || !Array.isArray(view.y) || !view.y.length || !view.y.every(key => typeof key === "string")) return "图表缺少坐标字段。";
  if (!view.data.every(row => scalar(row[view.x]) && view.y.every(key => row[key] === null || numeric(row[key])))) return "图表字段包含缺失值或无效数值，请查看原始输出。";
  if (view.type === "scatter" && !view.data.every(row => numeric(row[view.x]))) return "散点图的横坐标需要数值。";
  return "";
}

function domain(values, includeZero = false) {
  if (!values.length) return [0, 1];
  let min = Math.min(...values), max = Math.max(...values);
  if (includeZero) { min = Math.min(0, min); max = Math.max(0, max); }
  if (min === max) { const pad = Math.abs(min) * 0.05 || 1; min -= pad; max += pad; }
  return [min, max];
}

export function buildAnalysisPlot(view) {
  if (visualizationError(view) || !["line", "bar", "scatter"].includes(view.type)) return null;
  const width = 640, height = 300, left = 64, right = 620, top = 20, bottom = 235;
  const rows = view.data, fields = view.y;
  const values = rows.flatMap(row => fields.map(key => row[key])).filter(numeric);
  const y = scaleLinear().domain(domain(values, view.type === "bar")).range([bottom, top]).nice(5);
  const continuous = view.type !== "bar" && rows.every(row => numeric(row[view.x]));
  const indexes = rows.map((_, index) => index);
  const x = continuous ? scaleLinear().domain(domain(rows.map(row => row[view.x]))).range([left, right]).nice(6)
    : view.type === "bar" ? scaleBand().domain(indexes).range([left, right]).padding(0.2)
    : scalePoint().domain(indexes).range([left, right]).padding(0.2);
  const xPosition = (row, index) => continuous ? x(row[view.x]) : x(index) + (view.type === "bar" ? x.bandwidth() / 2 : 0);
  const xTicks = continuous ? x.ticks(6).map(value => ({ value, label: x.tickFormat(6)(value), position: x(value) }))
    : indexes.filter(index => index % Math.max(1, Math.ceil(rows.length / 8)) === 0).map(index => ({ value: index, label: displayAnalysisValue(rows[index][view.x]), position: xPosition(rows[index], index) }));
  const series = fields.map((key, seriesIndex) => {
    const allPoints = rows.map((row, index) => ({ x: xPosition(row, index), y: row[key] === null ? null : y(row[key]), label: `${view.x}: ${displayAnalysisValue(row[view.x])} · ${key}: ${displayAnalysisValue(row[key])}`, index }));
    const points = allPoints.filter(point => point.y !== null);
    const path = view.type === "line" ? line().defined(point => point.y !== null).x(point => point.x).y(point => point.y)(continuous ? [...allPoints].sort((a, b) => a.x - b.x) : allPoints) : null;
    const bars = view.type === "bar" ? rows.flatMap((row, index) => row[key] === null ? [] : [{ x: x(index) + seriesIndex * x.bandwidth() / fields.length, y: Math.min(y(0), y(row[key])), width: x.bandwidth() / fields.length, height: Math.abs(y(row[key]) - y(0)), label: allPoints[index].label }]) : [];
    return { key, points, path, bars, color: ["#2386a3", "#c36e26", "#8f6fd1", "#2f9a67", "#cf5b77", "#86702a"][seriesIndex % 6] };
  });
  return { width, height, left, right, top, bottom, hasValues: values.length > 0, xTicks, yTicks: y.ticks(5).map(value => ({ value, label: y.tickFormat(5)(value), position: y(value) })), series };
}
