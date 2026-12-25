// What the SDK must do on every runtime it supports, checked against the
// server of run.mjs, which starts this program with its URL and the directory
// of a function. It uses no test runner, since those differ between runtimes.
import assert from "node:assert/strict";
import process from "node:process";
import * as sdk from "@osvaldoandrade/sous";
import { deploy, ed25519Signer } from "@osvaldoandrade/sous/node";

// Read from the namespace, so that a name the package does not export fails
// the checks that use it and not the whole program.
const { SousApiError, SousClient, SousNetworkError, newIdempotencyKey } = sdk;
const [baseUrl, functionDir] = process.argv.slice(2);

// Each case has a tenant of its own, by which the server tells them apart.
const clientOf = (tenant, retry = { initialBackoffMs: 1, maxBackoffMs: 4 }) => new SousClient({ baseUrl, tenant, retry });
const receivedBy = async (tenant) => (await fetch(`${baseUrl}/received/${tenant}`)).json();
const keysOf = (requests) => requests.map((r) => r.headers["idempotency-key"]);

const checks = {
  "a GET is retried after 503": async () => {
    const { function: fn } = await clientOf("get-retried").functions.get("hello");
    assert.equal(fn.name, "hello");
    const requests = await receivedBy("get-retried");
    assert.equal(requests.length, 2);
    assert.match(requests[0].headers["user-agent"], /^sous-ts\//);
  },

  "a POST with a key is retried after a dropped connection, with the same key": async () => {
    await clientOf("post-keyed").functions.create({ name: "hello" }, { idempotencyKey: "create-hello-1" });
    assert.deepEqual(keysOf(await receivedBy("post-keyed")), ["create-hello-1", "create-hello-1"]);
  },

  // The fetch of a runtime must not send it again on its own either. Deno's
  // does so only on a connection it used before, which receivedBy leaves
  // behind, though not always in time: hence several calls.
  "a POST without a key is sent once when its connection drops": async () => {
    for (let calls = 1; calls <= 10; calls++) {
      await assert.rejects(clientOf("post-dropped").functions.create({ name: "hello" }), SousNetworkError);
      const requests = await receivedBy("post-dropped");
      assert.deepEqual(keysOf(requests), Array(calls).fill(undefined));
      assert.equal(requests.at(-1).body, '{"name":"hello"}');
    }
  },

  "a POST without a key or a body is sent once when its connection drops": async () => {
    for (let calls = 1; calls <= 10; calls++) {
      await assert.rejects(clientOf("rotate-dropped").signingKeys.rotate(), SousNetworkError);
      assert.equal((await receivedBy("rotate-dropped")).length, calls);
    }
  },

  "a POST without a key is sent once when it is refused": async () => {
    const error = await clientOf("post-refused").functions.create({ name: "hello" }).catch((e) => e);
    assert.ok(error instanceof SousApiError, String(error));
    assert.equal(error.code, "CS_STORAGE_UNAVAILABLE");
    assert.equal((await receivedBy("post-refused")).length, 1);
  },

  // The server takes an empty key for none, so a retry could do the work twice.
  "a POST with an empty key is sent once, without the header": async () => {
    for (const tenant of ["post-dropped", "post-refused"]) {
      for (const idempotencyKey of ["", "  "]) {
        const before = (await receivedBy(tenant)).length;
        await assert.rejects(clientOf(tenant).functions.create({ name: "hello" }, { idempotencyKey }));
        const sent = (await receivedBy(tenant)).slice(before);
        assert.deepEqual(keysOf(sent), [undefined], `${tenant}, key ${JSON.stringify(idempotencyKey)}`);
      }
    }
  },

  "newIdempotencyKey makes a new random key each time": async () => {
    const keys = Array.from({ length: 100 }, () => newIdempotencyKey());
    for (const key of keys) {
      assert.match(key, /^[0-9a-f]{32}$/);
    }
    assert.equal(new Set(keys).size, keys.length);
  },

  "a signal ends the wait for Retry-After": async () => {
    const sous = clientOf("wait-aborted", { maxBackoffMs: 60_000 });
    const started = Date.now();
    await assert.rejects(sous.functions.get("hello", { signal: AbortSignal.timeout(200) }), { name: "TimeoutError" });
    assert.ok(Date.now() - started < 5_000, `it ended after ${Date.now() - started} ms`);
    assert.equal((await receivedBy("wait-aborted")).length, 1);
  },

  "a name stays one segment of the path": async () => {
    await clientOf("path-escaped").functions.get("a/b?c");
    const [request] = await receivedBy("path-escaped");
    assert.equal(request.url, "/v1/tenants/path-escaped/namespaces/default/functions/a%2Fb%3Fc");
  },

  "a redirect of a function is its answer, not followed": async () => {
    const response = await clientOf("redirect").invocations.http("hello", "prod");
    assert.equal(response.status, 302);
    assert.equal(response.headers.get("location"), "/v1/web/redirect/followed");
    assert.equal((await receivedBy("redirect")).length, 1);
  },

  "a log is read as it arrives": async () => {
    const lines = [];
    // The server holds the second line until the first one was read.
    for await (const entry of clientOf("logs").logs.follow("a1", { signal: AbortSignal.timeout(5_000) })) {
      lines.push(entry.line);
      if (lines.length === 1) {
        await (await fetch(`${baseUrl}/release`)).text();
      }
    }
    assert.deepEqual(lines, ["first", "second"]);
  },

  // The example of wiki/Managing-Functions-Signing-and-SBOM.md, which
  // test/signing.test.ts pins on Node.
  "the signature is the one of the wiki's example": async () => {
    const sign = ed25519Signer("kid_0123456789ab", new Uint8Array(32).fill(1));
    const header = await sign({
      tenant: "acme-dev",
      namespace: "payments",
      function: "reconcile",
      draft: { draft_id: "drf_1", sha256: "b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec", size_bytes: 1, expires_at_ms: 1 },
      config: {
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
      },
    });
    assert.equal(header, "kid_0123456789ab:yB/TQJhpAsAK2HAHKKHuqJ+2Sxs/ZO/bYhNiewlMj1x9p8Sp7d2lPMyWglr+6soi5m+A4740m8xlnfxZTZsfAg==");
  },

  "a directory is deployed, signed": async () => {
    const sign = ed25519Signer("kid_1", new Uint8Array(32).fill(1));
    const result = await deploy(clientOf("deploy"), functionDir, { name: "hello", alias: "prod", sign });
    assert.equal(result.created, true);
    assert.equal(result.version.version, 4);
    const requests = await receivedBy("deploy");
    // The publish names the alias: no request follows it.
    assert.deepEqual(requests.map((r) => r.method), ["GET", "POST", "PUT", "POST"]);
    assert.equal(JSON.parse(requests[3].body).alias, "prod");
    assert.match(requests[3].headers["x-cs-signature"], /^kid_1:[A-Za-z0-9+/]{86}==$/);
  },

  "each create and each publish of a deploy has a key of its own": async () => {
    const before = (await receivedBy("deploy")).length;
    await deploy(clientOf("deploy"), functionDir, { name: "hello" });
    await deploy(clientOf("deploy"), functionDir, { name: "hello" });
    const posts = (await receivedBy("deploy")).slice(before).filter((r) => r.method === "POST");
    const keys = keysOf(posts);
    assert.equal(keys.length, 4);
    for (const key of keys) {
      assert.match(String(key), /^[0-9a-f]{32}$/);
    }
    assert.equal(new Set(keys).size, 4);
  },
};

let failed = 0;
for (const [name, check] of Object.entries(checks)) {
  try {
    await check();
    console.log(`PASS ${name}`);
  } catch (error) {
    failed++;
    console.log(`FAIL ${name}:`, error);
  }
}
if (failed > 0) {
  throw new Error(`${failed} of ${Object.keys(checks).length} checks failed`);
}
