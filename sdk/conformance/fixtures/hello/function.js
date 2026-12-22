// @ts-check
/// <reference path="../../../../internal/runtime/types/cs.d.ts" />

/**
 * Greets whoever the event names, and logs one line.
 * @param {{ name?: string }} event
 * @returns {CsResponse}
 */
export default function hello(event) {
  const name = (event && event.name) || "world";
  cs.log.info(`greeting ${name}`);
  return {
    statusCode: 200,
    body: JSON.stringify({ message: `hello, ${name}` }),
  };
}
