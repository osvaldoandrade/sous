// @ts-check
/// <reference path="../../../../internal/runtime/types/cs.d.ts" />

/**
 * Logs a line, waits until its gate is open and logs another, for the scenario
 * that reads a log while its function runs. With `open` in the event it opens
 * the gate instead: the scenario does so once it read the first line, so that
 * line was read while the function ran, however slow the machine is.
 * @param {{ gate: string, open?: boolean }} event
 * @returns {CsResponse}
 */
export default function liveLogger(event) {
  const gate = `conf-gate:${event.gate}`;
  if (event.open) {
    cs.kv.set(gate, "open", { ttlSeconds: 600 });
    return { statusCode: 200, body: "opened" };
  }
  cs.log.info("before the gate");
  while (cs.kv.get(gate) === null) {
    const next = Date.now() + 100;
    while (Date.now() < next) {
      // A function has no way to sleep.
    }
  }
  cs.log.info("after the gate");
  return { statusCode: 200, body: "done" };
}
