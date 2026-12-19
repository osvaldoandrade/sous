// @ts-check
/// <reference path="../../internal/runtime/types/cs.d.ts" />

/**
 * Counts the calls for each key in the tenant's key-value store. The
 * manifest lets it read and write keys under "count:" and nothing else.
 * @param {{ key?: string }} event
 * @param {CsContext} ctx
 * @returns {CsResponse}
 */
export default function counter(event, ctx) {
  const key = "count:" + (event.key || "default");
  const current = cs.kv.get(key);
  const next = (typeof current === "number" ? current : 0) + 1;
  cs.kv.set(key, next, { ttlSeconds: 86400 });
  return { statusCode: 200, body: JSON.stringify({ key, count: next }) };
}
