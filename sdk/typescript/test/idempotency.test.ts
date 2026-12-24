import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import { deployKey, randomKey } from "../src/idempotency.js";
import { SousError, newIdempotencyKey } from "../src/index.js";
import { clientOf, controlPlane, serve } from "./helpers.js";

const source = { files: { "manifest.json": '{"name":"hello"}', "function.js": "x" } };

// Gives the test another global crypto, or none, as a script on Node 18 has.
function withCrypto(t: TestContext, value: unknown): void {
  const own = Object.getOwnPropertyDescriptor(globalThis, "crypto");
  Object.defineProperty(globalThis, "crypto", { value, configurable: true, writable: true });
  t.after(() => {
    if (own === undefined) {
      Reflect.deleteProperty(globalThis, "crypto");
    } else {
      Object.defineProperty(globalThis, "crypto", own);
    }
  });
}

test("a key is the 16 bytes of the random source, in hexadecimal", () => {
  let asked = 0;
  const key = randomKey({
    getRandomValues: (bytes) => {
      asked = bytes.length;
      bytes.set([0, 1, 0xab, 0xff]);
    },
  });
  assert.equal(asked, 16);
  assert.equal(key, `0001abff${"0".repeat(24)}`);
  // The form the server takes.
  assert.match(key, /^[A-Za-z0-9_-]{8,128}$/);
});

test("newIdempotencyKey takes its bytes from Web Crypto", (t) => {
  withCrypto(t, { getRandomValues: (bytes: Uint8Array) => bytes.fill(0x5a) });
  assert.equal(newIdempotencyKey(), "5a".repeat(16));
});

test("newIdempotencyKey throws without Web Crypto, and makes no weaker key", (t) => {
  withCrypto(t, undefined);
  assert.throws(() => newIdempotencyKey(), SousError);
});

test("without Web Crypto, a deploy takes its keys from node:crypto", async (t) => {
  withCrypto(t, undefined);
  const server = await serve(t, controlPlane(false));
  await clientOf(server).functions.deploy(source);
  const keys = server.requests.filter((r) => r.method === "POST").map((r) => String(r.headers["idempotency-key"]));
  assert.equal(new Set(keys).size, 2);
  for (const key of keys) {
    assert.match(key, /^[0-9a-f]{32}$/);
  }
});

test("without any secure source, the key of a deploy is an error", async (t) => {
  withCrypto(t, undefined);
  await assert.rejects(
    deployKey(async () => undefined),
    SousError,
  );
});

test("a deploy that cannot make its keys sends nothing", async (t) => {
  withCrypto(t, {
    getRandomValues: () => {
      throw new Error("no entropy");
    },
  });
  const server = await serve(t, controlPlane(false));
  await assert.rejects(clientOf(server).functions.deploy(source), /no entropy/);
  assert.equal(server.requests.length, 0);
});
