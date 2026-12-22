// What a signature of a version covers, as
// wiki/Managing-Functions-Signing-and-SBOM.md, "The signed payload", lays it
// out and internal/signing builds it: the key, the bundle, the function and
// the digest of the canonical form of the version's configuration.
import { SousError } from "./errors.js";
import type { VersionConfig } from "./models.js";

/** What a signature of a version covers. */
export interface SigningPayloadRequest {
  /** The sha256 of the bundle of the version, 64 hex digits. */
  bundleSha256: string;
  tenant: string;
  namespace: string;
  function: string;
  /** The configuration the version is stored with: the manifest's defaults filled in. */
  config: VersionConfig;
}

// Opens every payload of this layout; a new layout gets a new magic.
const payloadMagic = "cs.bundle.signature.v2\u0000";

/**
 * The canonical form of a configuration that the signature covers: every
 * member present, a list or an object it leaves out or sets to null empty,
 * the durability only when it is not the default, sync, the logs only when
 * they are not the default, end, and the sampling only when there is a
 * policy, with every member of it, serialized with the JSON Canonicalization
 * Scheme of RFC 8785.
 */
export function canonicalConfigJson(config: VersionConfig): string {
  const authz = config.authz ?? {};
  return canonicalJson({
    authz: {
      invoke_cadence_roles: authz.invoke_cadence_roles ?? [],
      invoke_http_roles: authz.invoke_http_roles ?? [],
      invoke_schedule_roles: authz.invoke_schedule_roles ?? [],
    },
    // The capabilities are taken as they are, null values inside them included.
    capabilities: config.capabilities ?? {},
    ...(config.durability !== undefined && config.durability !== "sync" ? { durability: config.durability } : {}),
    env: config.env ?? {},
    ...(config.logs !== undefined && config.logs !== "end" ? { logs: config.logs } : {}),
    max_concurrency: config.max_concurrency ?? 0,
    memory_mb: config.memory_mb ?? 0,
    ...(config.sampling === undefined || config.sampling === null ? {} : { sampling: canonicalSampling(config.sampling) }),
    secrets: config.secrets ?? [],
    timeout_ms: config.timeout_ms ?? 0,
  });
}

/** A sampling policy as the canonical form has it: every member present. */
function canonicalSampling(policy: NonNullable<VersionConfig["sampling"]>): Record<string, unknown> {
  return {
    head_per_minute: policy.head_per_minute ?? 0,
    mode: policy.mode ?? "",
    probability: policy.probability ?? 0,
    tail_on_error: policy.tail_on_error ?? false,
    tail_on_slow_ms: policy.tail_on_slow_ms ?? 0,
  };
}

/**
 * The bytes that the signature of a version signs with the key kid: the
 * magic, then each of kid, the raw bundle sha256, tenant, namespace,
 * function and the SHA-256 of the canonical configuration, each after its
 * length as a big-endian uint32.
 */
export async function signingPayload(kid: string, request: SigningPayloadRequest): Promise<Uint8Array> {
  checkKid(kid);
  if (!/^[0-9a-fA-F]{64}$/.test(request.bundleSha256)) {
    throw new SousError(`the bundle sha256 ${JSON.stringify(request.bundleSha256)} is not 64 hex digits`);
  }
  const encoder = new TextEncoder();
  const digest = await sha256(encoder.encode(canonicalConfigJson(request.config)));
  const fields = [
    encoder.encode(kid),
    hexBytes(request.bundleSha256),
    encoder.encode(request.tenant),
    encoder.encode(request.namespace),
    encoder.encode(request.function),
    digest,
  ];
  const magic = encoder.encode(payloadMagic);
  const out = new Uint8Array(magic.length + fields.reduce((n, f) => n + 4 + f.length, 0));
  const view = new DataView(out.buffer);
  out.set(magic);
  let at = magic.length;
  for (const field of fields) {
    view.setUint32(at, field.length);
    out.set(field, at + 4);
    at += 4 + field.length;
  }
  return out;
}

/** The X-CS-Signature header of a signature: the key id, a colon, and the signature in standard base64. */
export function signatureHeader(kid: string, signature: Uint8Array): string {
  checkKid(kid);
  let binary = "";
  for (const byte of signature) {
    binary += String.fromCharCode(byte);
  }
  return `${kid}:${btoa(binary)}`;
}

/**
 * The SHA-256 of bytes: with Web Crypto where the runtime has it, and with
 * the code below on Node 18, whose scripts have no global crypto.
 */
export async function sha256(bytes: Uint8Array): Promise<Uint8Array> {
  const subtle = (globalThis as { crypto?: { subtle?: SubtleCrypto } }).crypto?.subtle;
  if (subtle !== undefined) {
    return new Uint8Array(await subtle.digest("SHA-256", bytes as Uint8Array<ArrayBuffer>));
  }
  return sha256Portable(bytes);
}

/** Throws unless kid could be a key id: 1 to 64 letters, digits, - and _. */
export function checkKid(kid: string): void {
  if (!/^[A-Za-z0-9_-]{1,64}$/.test(kid)) {
    throw new SousError(`${JSON.stringify(kid)} is not a key id: 1 to 64 letters, digits, - and _`);
  }
}

function hexBytes(hex: string): Uint8Array {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(hex.slice(2 * i, 2 * i + 2), 16);
  }
  return out;
}

// RFC 8785: no whitespace; the members of an object sorted by their names in
// UTF-16 code units, which is what sort() compares; strings and numbers as
// ECMAScript's JSON.stringify writes them.
function canonicalJson(value: unknown): string {
  if (value === null) {
    return "null";
  }
  switch (typeof value) {
    case "boolean":
      return String(value);
    case "number":
      if (!Number.isFinite(value)) {
        throw new SousError(`the configuration holds ${value}, which JSON cannot hold`);
      }
      return JSON.stringify(value);
    case "string":
      if (/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(value)) {
        throw new SousError("the configuration holds a string that is not valid Unicode");
      }
      return JSON.stringify(value);
    case "object": {
      if (Array.isArray(value)) {
        return `[${value.map(canonicalJson).join(",")}]`;
      }
      const members = Object.entries(value as Record<string, unknown>).filter(([, member]) => member !== undefined);
      members.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      return `{${members.map(([name, member]) => `${JSON.stringify(name)}:${canonicalJson(member)}`).join(",")}}`;
    }
    default:
      throw new SousError(`the configuration holds a ${typeof value}, which JSON cannot hold`);
  }
}

// FIPS 180-4.
const roundConstants = [
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01,
  0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc,
  0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
  0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08,
  0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
  0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/** SHA-256 in plain code, for a runtime without Web Crypto. */
export function sha256Portable(bytes: Uint8Array): Uint8Array {
  const blocks = Math.ceil((bytes.length + 9) / 64);
  const padded = new Uint8Array(blocks * 64);
  padded.set(bytes);
  padded[bytes.length] = 0x80;
  const view = new DataView(padded.buffer);
  view.setUint32(padded.length - 8, Math.floor(bytes.length / 0x20000000));
  view.setUint32(padded.length - 4, (bytes.length * 8) >>> 0);
  const state = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
  const schedule = new Array<number>(64).fill(0);
  const rotr = (x: number, n: number): number => (x >>> n) | (x << (32 - n));
  for (let offset = 0; offset < padded.length; offset += 64) {
    for (let i = 0; i < 64; i++) {
      if (i < 16) {
        schedule[i] = view.getUint32(offset + 4 * i);
        continue;
      }
      const w15 = schedule[i - 15] ?? 0;
      const w2 = schedule[i - 2] ?? 0;
      const s0 = rotr(w15, 7) ^ rotr(w15, 18) ^ (w15 >>> 3);
      const s1 = rotr(w2, 17) ^ rotr(w2, 19) ^ (w2 >>> 10);
      schedule[i] = ((schedule[i - 16] ?? 0) + s0 + (schedule[i - 7] ?? 0) + s1) >>> 0;
    }
    let [a, b, c, d, e, f, g, h] = state as [number, number, number, number, number, number, number, number];
    for (let i = 0; i < 64; i++) {
      const t1 = (h + (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) + ((e & f) ^ (~e & g)) + (roundConstants[i] ?? 0) + (schedule[i] ?? 0)) >>> 0;
      const t2 = ((rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) >>> 0;
      h = g;
      g = f;
      f = e;
      e = (d + t1) >>> 0;
      d = c;
      c = b;
      b = a;
      a = (t1 + t2) >>> 0;
    }
    [a, b, c, d, e, f, g, h].forEach((value, i) => {
      state[i] = ((state[i] ?? 0) + value) >>> 0;
    });
  }
  const out = new Uint8Array(32);
  const outView = new DataView(out.buffer);
  state.forEach((value, i) => outView.setUint32(4 * i, value));
  return out;
}
