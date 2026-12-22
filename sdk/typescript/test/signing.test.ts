import assert from "node:assert/strict";
import { createHash, createPrivateKey, createPublicKey, randomBytes } from "node:crypto";
import { test } from "node:test";
import { SousError, canonicalConfigJson, signatureHeader, signingPayload, type SignRequest, type VersionConfig } from "../src/index.js";
import { ed25519Signer } from "../src/node/index.js";
import { sha256, sha256Portable } from "../src/signing.js";

// The example of wiki/Managing-Functions-Signing-and-SBOM.md, "The
// configuration digest", which internal/signing pins as well.
const example: VersionConfig = {
  timeout_ms: 5000,
  memory_mb: 128,
  max_concurrency: 4,
  env: { MODE: "prod", GREETING: "olá <world>" },
  capabilities: {
    kv: { prefixes: ["ctr:"], ops: ["get", "set"] },
    codeq: { publish_topics: ["jobs.*"] },
    http: { allow_hosts: ["api.example.com"], timeout_ms: 2500 },
  },
  authz: { invoke_http_roles: ["cs:function:invoke:http"] },
  secrets: ["DB_URL=vault/payments#url"],
};
const canonical =
  '{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":["cs:function:invoke:http"],"invoke_schedule_roles":[]},' +
  '"capabilities":{"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["api.example.com"],"timeout_ms":2500},"kv":{"ops":["get","set"],"prefixes":["ctr:"]}},' +
  '"env":{"GREETING":"olá <world>","MODE":"prod"},"max_concurrency":4,"memory_mb":128,"secrets":["DB_URL=vault/payments#url"],"timeout_ms":5000}';
const kid = "kid_0123456789ab";
const seed = new Uint8Array(32).fill(1);
const bundleSha256 = "b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec";
const request: SignRequest = {
  tenant: "acme-dev",
  namespace: "payments",
  function: "reconcile",
  draft: { draft_id: "drf_1", sha256: bundleSha256, size_bytes: 1, expires_at_ms: 1 },
  config: example,
};
const header = "kid_0123456789ab:yB/TQJhpAsAK2HAHKKHuqJ+2Sxs/ZO/bYhNiewlMj1x9p8Sp7d2lPMyWglr+6soi5m+A4740m8xlnfxZTZsfAg==";

const hex = (bytes: Uint8Array): string => Buffer.from(bytes).toString("hex");

test("the wiki's example: its canonical bytes, digest, payload and header", async () => {
  assert.equal(canonicalConfigJson(example), canonical);
  assert.equal(hex(await sha256(new TextEncoder().encode(canonical))), "acc0fc6d9ecef5dd35e87077da1185a0d4cff66cd895150431c922c96fdb8177");
  const payload = await signingPayload(kid, { bundleSha256, tenant: "acme-dev", namespace: "payments", function: "reconcile", config: example });
  assert.equal(createHash("sha256").update(payload).digest("hex"), "2a6f7b9fdd68d36b5f5d4c4b8430022197b16d77c5880be17266cce55f603d16");
  assert.equal(await ed25519Signer(kid, seed)(request), header);
});

test("the durability is in the canonical form when it is async, and the default leaves the form as it was", async () => {
  assert.equal(canonicalConfigJson({ ...example, durability: "sync" }), canonical);
  const async = canonicalConfigJson({ ...example, durability: "async" });
  assert.ok(async.includes(',"durability":"async","env":'), async);
  // internal/signing pins the same digest.
  assert.equal(hex(await sha256(new TextEncoder().encode(async))), "e10af0b9b9e23cce1629a17bda3c1af587b5bf055a4655d7b71ab43238075b95");
});

test("the sampling is in the canonical form when there is a policy, with every member, and none leaves the form as it was", async () => {
  assert.equal(canonicalConfigJson({ ...example, sampling: undefined }), canonical);
  const tail = canonicalConfigJson({ ...example, sampling: { mode: "tail", tail_on_error: true, tail_on_slow_ms: 250 } });
  assert.ok(
    tail.includes(',"sampling":{"head_per_minute":0,"mode":"tail","probability":0,"tail_on_error":true,"tail_on_slow_ms":250},"secrets":'),
    tail,
  );
  // internal/signing pins the same digest.
  assert.equal(hex(await sha256(new TextEncoder().encode(tail))), "62a6123ad62829dd4d6d45ff5b7ea8cfd3fe72a94f7e9e711c64662523235220");
  assert.ok(canonicalConfigJson({ ...example, sampling: {} }).includes(',"sampling":{"head_per_minute":0,"mode":"","probability":0,"tail_on_error":false,"tail_on_slow_ms":0},'));
  assert.ok(canonicalConfigJson({ ...example, sampling: { mode: "probabilistic", probability: 0.05 } }).includes('"probability":0.05,'));
});

test("the logs are in the canonical form when they are live, and the default leaves the form as it was", async () => {
  assert.equal(canonicalConfigJson({ ...example, logs: "end" }), canonical);
  const live = canonicalConfigJson({ ...example, logs: "live" });
  assert.ok(live.includes(',"logs":"live","max_concurrency":'), live);
  // internal/signing pins the same digest.
  assert.equal(hex(await sha256(new TextEncoder().encode(live))), "830a13812e7a651fbf312ac254b51dc358a1af7610fb17e030430d6ea0ebe761");
});

test("the signer takes the 64-byte key that rotate returns, or its seed, as bytes or base64", async () => {
  const der = Buffer.concat([Buffer.from("302e020100300506032b657004220420", "hex"), Buffer.from(seed)]);
  const publicKey = createPublicKey(createPrivateKey({ key: der, format: "der", type: "pkcs8" })).export({ format: "der", type: "spki" }).subarray(-32);
  const full = Buffer.concat([Buffer.from(seed), publicKey]);
  assert.equal(await ed25519Signer(kid, new Uint8Array(full))(request), header);
  assert.equal(await ed25519Signer(kid, full.toString("base64"))(request), header);
  assert.equal(await ed25519Signer(kid, Buffer.from(seed).toString("base64"))(request), header);
  const mismatched = Buffer.concat([Buffer.from(seed), Buffer.alloc(32, 2)]);
  assert.throws(() => ed25519Signer(kid, mismatched), SousError);
  assert.throws(() => ed25519Signer(kid, new Uint8Array(31)), SousError);
  assert.throws(() => ed25519Signer("not a kid", seed), SousError);
});

test("the canonical form has every member, empty when left out or null, and keeps nulls inside capabilities", () => {
  assert.equal(
    canonicalConfigJson({}),
    '{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":[],"invoke_schedule_roles":[]},"capabilities":{},"env":{},"max_concurrency":0,"memory_mb":0,"secrets":[],"timeout_ms":0}',
  );
  assert.equal(
    canonicalConfigJson({ env: null, capabilities: { kv: { prefixes: null, ops: null }, http: { timeout_ms: 0 } }, authz: { invoke_http_roles: null } }),
    '{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":[],"invoke_schedule_roles":[]},"capabilities":{"http":{"timeout_ms":0},"kv":{"ops":null,"prefixes":null}},"env":{},"max_concurrency":0,"memory_mb":0,"secrets":[],"timeout_ms":0}',
  );
});

test("the canonical form writes strings and numbers as ECMAScript does, and sorts names by UTF-16 units", () => {
  const capabilities = { "\u{1F600}": 1, "\uFFFF": 2, b: [1e21, 1e-7, 0.5, -0], a: 'q"\\\n\u0001é' };
  const text = canonicalConfigJson({ capabilities });
  const member = text.slice(text.indexOf('"capabilities":') + '"capabilities":'.length, text.indexOf(',"env":'));
  // U+1F600 is the units D83D DE00, which sort before FFFF, though its code point is above it.
  assert.equal(member, '{"a":"q\\"\\\\\\n\\u0001é","b":[1e+21,1e-7,0.5,0],"\u{1F600}":1,"\uFFFF":2}');
  assert.throws(() => canonicalConfigJson({ env: { BAD: "\uD800" } }), SousError);
});

test("the payload refuses a bundle sha256 that is not 64 hex digits, and a header a key id that is not one", async () => {
  await assert.rejects(signingPayload(kid, { bundleSha256: "abc", tenant: "t", namespace: "n", function: "f", config: {} }), SousError);
  assert.throws(() => signatureHeader("a:b", new Uint8Array(64)), SousError);
});

test("the portable SHA-256 is the SHA-256 of node:crypto at every length of a block and around it", async () => {
  for (let length = 0; length <= 200; length++) {
    const bytes = randomBytes(length);
    assert.equal(hex(sha256Portable(bytes)), createHash("sha256").update(bytes).digest("hex"), `length ${length}`);
  }
  const large = randomBytes(100_003);
  assert.equal(hex(sha256Portable(large)), createHash("sha256").update(large).digest("hex"));
  assert.equal(hex(await sha256(large)), hex(sha256Portable(large)));
});
