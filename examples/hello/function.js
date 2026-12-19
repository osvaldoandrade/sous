// @ts-check
/// <reference path="../../internal/runtime/types/cs.d.ts" />

/**
 * Greets whoever the event names.
 * @param {{ name?: string }} event
 * @param {CsContext} ctx
 * @returns {CsResponse}
 */
export default function hello(event, ctx) {
  const name = event.name || "world";
  cs.log.info(`greeting ${name} for ${ctx.principal.sub}`);
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ message: `hello, ${name}` }),
  };
}
