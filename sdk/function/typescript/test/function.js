// @ts-check
// A function in JavaScript, checked as an editor checks it with the package:
// JSDoc names the types, and the globals need no import.

/**
 * @param {CsEvents["subscription"]} event
 * @param {CsContext} ctx
 * @returns {CsResponse | { ok: boolean }}
 */
export default function handle(event, ctx) {
  if (ctx.trigger.type === "subscription") {
    const seen = cs.kv.setIf("idem:" + ctx.trigger.source.envelope_id, true, { ifAbsent: true, ttlSeconds: 86400 });
    if (!seen) {
      return { statusCode: 200, body: "duplicate" };
    }
  }
  try {
    cs.codeq.publish("jobs.done", event);
  } catch (e) {
    if (e instanceof CsError && e.retryable) {
      throw new CsError("PUBLISH_FAILED", "try again", { retryable: true, cause: e });
    }
    throw e;
  }
  return { ok: true };
}

/** @type {CsHandler<CsHttpEvent>} */
export const web = (event) => ({ statusCode: 200, body: atob(event.body) });

// @ts-expect-error the context has no such field.
export const missing = (/** @type {CsContext} */ ctx) => ctx.region;
