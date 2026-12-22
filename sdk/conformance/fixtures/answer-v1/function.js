// @ts-check
/// <reference path="../../../../internal/runtime/types/cs.d.ts" />

/**
 * Answers which code runs: this is the first of two, which an alias moves
 * between.
 * @returns {CsResponse}
 */
export default function answer() {
  return { statusCode: 200, body: "v1" };
}
