import { SousError } from "./errors.js";

/** The part of Web Crypto that a key needs. */
export interface RandomSource {
  getRandomValues(bytes: Uint8Array<ArrayBuffer>): unknown;
}

/**
 * A new random key for the `idempotencyKey` of a call: 32 hexadecimal
 * characters. Make the key once for each operation, before its first
 * attempt: a new key on each attempt runs the operation again.
 *
 * It needs Web Crypto, and throws a SousError without it. Scripts on Node 18
 * have none until they set `globalThis.crypto` to the `webcrypto` of
 * `node:crypto`.
 */
export function newIdempotencyKey(): string {
  return randomKey(webCrypto());
}

/**
 * A new random key for a call that a deploy makes: from Web Crypto, or else
 * from node:crypto, so that a deploy also runs on Node 18 as it is.
 */
export async function deployKey(fallback: () => Promise<RandomSource | undefined> = nodeCrypto): Promise<string> {
  return randomKey(webCrypto() ?? (await fallback()));
}

/** A key of 16 bytes of source, in hexadecimal. It throws without a source: no other randomness will do. */
export function randomKey(source: RandomSource | undefined): string {
  if (source === undefined) {
    throw new SousError(
      "an Idempotency-Key needs a secure random source, and this runtime has no globalThis.crypto: on Node 18, set it to the webcrypto of node:crypto",
    );
  }
  const bytes = new Uint8Array(16);
  source.getRandomValues(bytes);
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

function webCrypto(): RandomSource | undefined {
  return (globalThis as { crypto?: RandomSource }).crypto;
}

async function nodeCrypto(): Promise<RandomSource | undefined> {
  // Not a literal in the import: the core builds without the types of Node,
  // and a bundler for browsers must not look for the module.
  const name = "node:crypto";
  try {
    const module = (await import(/* webpackIgnore: true */ /* @vite-ignore */ name)) as { webcrypto?: RandomSource };
    return module.webcrypto;
  } catch {
    return undefined;
  }
}
