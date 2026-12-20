import test from "node:test";
import assert from "node:assert/strict";
import NodeConfigForm from "../src/components/node-config-form.js";

const form = await import("../src/parameter-form.js").catch(() => ({}));

test("typed parameter rows preserve false, zero, empty text and nested settings", () => {
  const rows = [
    { name: "duration", type: "number", value: "0" },
    { name: "enabled", type: "boolean", value: "false" },
    { name: "note", type: "string", value: "" },
    { name: "scan", type: "json", value: '{"min":2}' },
  ];
  assert.deepEqual(form.rowsToParameters(rows), { duration: 0, enabled: false, note: "", scan: { min: 2 } });
  assert.throws(() => form.rowsToParameters([{ name: "angle", type: "number", value: "" }]), /数字/);
  assert.throws(() => form.rowsToParameters([{ name: "x", value: "a" }, { name: "x", value: "b" }]), /重复/);
});

test("override form inherits defaults and serializes only explicitly enabled settings", () => {
  const rows = form.parameterRows({ angle: 80 }, { angle: 70, enabled: false }, true);
  assert.deepEqual(form.rowsToParameters(rows), { angle: 80 });
  rows.find(row => row.name === "enabled").inherited = false;
  assert.deepEqual(form.rowsToParameters(rows), { angle: 80, enabled: false });
  rows.find(row => row.name === "angle").inherited = true;
  assert.deepEqual(form.rowsToParameters(rows), { enabled: false });
});

test("custom parameter cannot shadow an inherited row with the same name", () => {
  const rows = form.parameterRows({}, { angle: 70 }, true);
  rows.push({ name: "angle", type: "number", value: "80" });
  assert.throws(() => form.rowsToParameters(rows), /重复/);
});

test("invalid structured config keeps sibling values while the user finishes typing", () => {
  let model = '{"component_id":"device-a","settings":{"min":1}}';
  let error = "";
  const state = { ...(NodeConfigForm.data?.() || {}), ...NodeConfigForm.methods,
    $emit(event, value) { if (event === "update:modelValue") model = value; if (event === "validity") error = value; } };
  Object.defineProperty(state, "value", { get: () => JSON.parse(model) });
  const field = { key: "settings", type: "object", required: true };
  state.update(field, '{"min":');
  assert.equal(JSON.parse(model).component_id, "device-a");
  assert.ok(error);
  state.update(field, '{"min":2}');
  assert.deepEqual(JSON.parse(model), { component_id: "device-a", settings: { min: 2 } });
  assert.equal(error, "");
});

test("condition comparison value offers a type choice and accepts numeric thresholds", () => {
  let model = { value: true };
  const state = { ...(NodeConfigForm.data?.() || {}), ...NodeConfigForm.methods,
    schema: { properties: { value: { $ref: '#/$defs/JsonValue' } }, required: ['value'] },
    $emit(event, value) { if (event === "update:modelValue") model = JSON.parse(value); } };
  Object.defineProperty(state, "value", { get: () => model });
  const field = NodeConfigForm.computed.fields.call(state)[0];
  assert.equal(field.dynamic, true);
  state.changeValueType(field, "number");
  state.update(NodeConfigForm.computed.fields.call(state)[0], "13.5");
  assert.equal(model.value, 13.5);
});
