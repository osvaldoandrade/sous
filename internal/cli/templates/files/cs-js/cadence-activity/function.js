// @ts-check
/// <reference path="./cs.d.ts" />
// cs.d.ts declares what the runtime gives the function; the npm package
// @osvaldoandrade/sous-function ships it too (see README.md).
// Cadence activity handler. The Cadence poller delivers the
// activity payload as `event` and sets ctx.trigger.type === "cadence".
// See https://github.com/osvaldoandrade/sous/wiki/Event-Sources-Cadence-Activities for the WorkerBinding contract.
/**
 * @param {any} event
 * @param {CsContext} ctx
 */
export default async function handle(event, ctx) {
  const activity = event && event.cadence ? event.cadence.activityType : null
  cs.log.info("activity", { template: "cadence-activity", name: "{{.Name}}", activity, activation_id: ctx.activation_id })

  // The poller does not decode the input: input.raw_base64 holds the bytes
  // Cadence delivered, JSON when a Sous workflow scheduled the activity.
  const raw = event && event.input ? event.input.raw_base64 : ""
  const input = raw ? JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(raw))) : null

  // Heartbeat is only valid for cadence-triggered invocations; guard so the
  // function also runs under `cs fn test` (trigger.type === "api"). Once the
  // workflow asks to cancel the activity, it throws a CsError with the code
  // CS_CADENCE_CANCELED, which ends the activity as canceled.
  if (ctx.trigger && ctx.trigger.type === "cadence") {
    cs.cadence.heartbeat({ activation_id: ctx.activation_id })
  }

  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ok: true, result: input }),
    isBase64Encoded: false
  }
}
