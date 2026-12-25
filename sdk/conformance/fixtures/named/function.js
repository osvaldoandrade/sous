// @ts-check
/// <reference path="../../../../internal/runtime/types/cs.d.ts" />

/**
 * Answers its name. Its manifest names the function named-by-manifest, and
 * its directory is named otherwise: a deploy that is given no name takes the
 * manifest's.
 * @returns {CsResponse}
 */
export default function named() {
  return { statusCode: 200, body: "named-by-manifest" };
}
