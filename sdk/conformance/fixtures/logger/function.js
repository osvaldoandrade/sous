// @ts-check
/// <reference path="../../../../internal/runtime/types/cs.d.ts" />

/**
 * Logs three lines, for the scenarios that read a log by pages and follow it.
 * @returns {CsResponse}
 */
export default function logger() {
  for (let i = 1; i <= 3; i++) {
    cs.log.info(`line ${i} of 3`);
  }
  return { statusCode: 200, body: "logged 3 lines" };
}
