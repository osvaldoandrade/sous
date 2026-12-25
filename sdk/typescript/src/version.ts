// The release of this SDK, which the User-Agent of every request names.
// `npm version` keeps it equal to the version in package.json through
// scripts/version.mjs, and a test fails when the two differ.
export const VERSION = "0.0.0-dev";

/**
 * The User-Agent of the requests of the SDK, those of a client and those of
 * an API-key source: the product the caller gave, if any, then
 * sous-ts/<version>, as the Go SDK writes sous-go/<version>.
 */
export function userAgentOf(product: string | undefined): string {
  const given = product?.trim() ?? "";
  return given === "" ? `sous-ts/${VERSION}` : `${given} sous-ts/${VERSION}`;
}
