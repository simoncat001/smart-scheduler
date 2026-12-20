import { requestJson } from "../workflow-api.js";

export function createPlanningApi(fetcher) {
  const request = (path, method = "GET", data) => requestJson("/api/v1/planning" + path, {
    method, ...(data !== undefined && { body: JSON.stringify(data) }),
  }, fetcher);
  const encode = encodeURIComponent;
  return {
    board: (mode, horizon) => request("/board?" + new URLSearchParams({ mode, horizon })),
    preflight: body => request("/preflight", "POST", body),
    revision: () => request("/revision"),
    deviceSuggestions: () => request("/device-suggestions"),
    simulate: body => request("/simulate", "POST", body),
    compare: body => request("/compare", "POST", body),
    apply: token => request("/apply", "POST", { token, confirmed: true }),
    resource: (id, body) => request("/resources/" + encode(id), "PUT", body),
    release: (id, reason) => request("/release/" + encode(id), "POST", { confirmed: true, reason }),
    observations: (metric, names) => request("/observations?" + new URLSearchParams({ metric, parameters: names.join(",") })),
    experiment: body => request("/experiment", "POST", body),
  };
}

export const planningApi = createPlanningApi();

export function errorText(error) {
  if (error.status === 409) return (typeof error.detail === "string" ? error.detail : error.message) + " 请重新读取后核对。";
  if (Array.isArray(error.detail)) return error.detail.map(item => item.msg).join("，");
  return error.message || "请求失败，请稍后重试。";
}
