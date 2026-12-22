// @ts-check
/// <reference path="./cs.d.ts" />
// cs.d.ts declares what the runtime gives the function; the npm package
// @osvaldoandrade/sous-function ships it too (see README.md).
/**
 * @param {any} event
 * @param {CsContext} ctx
 */
export default async function handle(event, ctx) {
  cs.log.info("request", { template: "http-handler", name: "{{.Name}}", activation_id: ctx.activation_id })

  if (ctx.trigger.type !== "http" && ctx.trigger.type !== "api") {
    // A failure with a code of the function's own. retryable: false tells
    // queued work, such as a tick of a schedule, not to run it again.
    throw new CsError("WRONG_TRIGGER", "this function answers requests, not " + ctx.trigger.type, { retryable: false })
  }

  // Through the HTTP gateway the event is the request, and its body comes in
  // base64; TextDecoder and Uint8Array.fromBase64 read it as other JavaScript
  // runtimes do. With cs invoke or cs fn test the event is the JSON passed.
  let input = event
  if (event && event.isBase64Encoded) {
    const text = new TextDecoder().decode(Uint8Array.fromBase64(event.body || ""))
    try {
      input = text ? JSON.parse(text) : null
    } catch (e) {
      cs.log.warn("the body is not JSON:", e)
      return { statusCode: 400, headers: { "content-type": "application/json" }, body: JSON.stringify({ error: "the body is not JSON" }) }
    }
  }

  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ok: true, input }),
    isBase64Encoded: false
  }
}
