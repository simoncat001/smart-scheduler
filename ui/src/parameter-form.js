export function parameterType(value) {
  return value !== null && ["string", "number", "boolean"].includes(typeof value) ? typeof value : "json";
}

export function parameterRows(values = {}, defaults = {}, override = false) {
  return Object.entries({ ...defaults, ...values }).map(([name, value]) => ({
    name, type: parameterType(value), value: typeof value === "object" ? JSON.stringify(value, null, 2) : String(value),
    inherited: override && !Object.hasOwn(values, name), hasDefault: Object.hasOwn(defaults, name),
  }));
}

export function rowsToParameters(rows) {
  const entries = []; const seen = new Set();
  for (const row of rows) {
    const name = row.name.trim();
    if (!name || name.length > 128) throw new Error("请填写参数名（最多 128 字符）");
    if (seen.has(name)) throw new Error(`参数名重复：${name}`);
    seen.add(name);
    if (row.inherited) continue;
    let value = row.value;
    if (row.type === "number") {
      if (!String(value).trim() || !Number.isFinite(Number(value))) throw new Error(`${name} 需要有效数字`);
      value = Number(value);
    } else if (row.type === "boolean") value = value === true || value === "true";
    else if (row.type === "json") {
      try { value = JSON.parse(value); } catch { throw new Error(`${name} 的 JSON 格式不正确`); }
    }
    entries.push([name, value]);
  }
  return Object.fromEntries(entries);
}

export function objectJson(text, label = "参数") {
  let value;
  try { value = JSON.parse(text); } catch { throw new Error(`${label} JSON 格式不正确`); }
  if (!value || Array.isArray(value) || typeof value !== "object") throw new Error(`${label} 必须是 JSON 对象`);
  return value;
}

export const CONFIG_LABELS = {
  instruction: "分析要求",
  instrument_code: "设备类型", component_id: "设备编号（选填）", action: "执行动作",
  parser_id: "解析方式", source_kind: "数据来源", source_id: "数据源编号",
  field: "判断字段", value_path: "数值路径（可选）", operator: "比较方式", value: "比较值", match_route: "满足条件时", default_route: "其他情况", policy: "汇合方式",
};
