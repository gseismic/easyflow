function dagUrl(dagId, action) {
  return `/api/workflows/${action}?${new URLSearchParams({ dag_id: dagId })}`;
}

export const dagDetailUrl = (dagId) => dagUrl(dagId, "detail");
export const pauseDagUrl = (dagId) => dagUrl(dagId, "pause");
export const triggerDagUrl = (dagId) => dagUrl(dagId, "trigger");
export const backfillPreviewUrl = (dagId) => dagUrl(dagId, "backfill-preview");

export function triggerRequestBody(conf) {
  let value;
  try {
    value = JSON.parse(conf);
  } catch {
    throw new Error("运行参数必须是有效的 JSON 对象。");
  }
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw new Error("运行参数必须是 JSON 对象。");
  // 只用解析结果验证结构，直接嵌入已验证的原文，避免 Number 舍入业务 ID。
  return `{"conf":${conf}}`;
}

export function dagSourceUrl(dagId, runId = "") {
  const params = new URLSearchParams({ dag_id: dagId });
  if (runId) params.set("run_id", runId);
  return `/api/workflows/source?${params}`;
}
