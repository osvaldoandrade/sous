import assert from "node:assert/strict";
import { test } from "node:test";
import { AnswerTooLargeError, SousApiError, SousClient, SousError, SousNetworkError } from "../src/index.js";
import { clientOf, closedUrl, collect, functionRecord, sendError, sendJson, serve } from "./helpers.js";

// The most bytes of an answer the client reads, as the Go SDK reads them.
const bound = 32 * 1024 * 1024;

// A client whose fetch answers every request with answer(), and how many requests it got.
function answering(answer: () => Response): { sous: SousClient; requests: () => number } {
  let requests = 0;
  const fetcher: typeof fetch = () => {
    requests++;
    return Promise.resolve(answer());
  };
  const sous = new SousClient({ baseUrl: "http://sous.test", tenant: "acme", fetch: fetcher, retry: { initialBackoffMs: 1, maxBackoffMs: 4 } });
  return { sous, requests: () => requests };
}

test("an answer of 32 MiB is read whole, as in the Go SDK", async () => {
  const head = `{"function":${JSON.stringify(functionRecord("hello"))},"aliases":[],"latest_version":null,"pad":"`;
  const json = new TextEncoder().encode(`${head}${"a".repeat(bound - head.length - 2)}"}`);
  assert.equal(json.byteLength, bound);
  const detail = answering(() => new Response(json, { status: 200, headers: { "content-type": "application/json" } }));
  assert.equal((await detail.sous.functions.get("hello")).function.name, "hello");
  const sbom = answering(() => new Response(new Uint8Array(bound).fill(0x61), { status: 200 }));
  assert.equal((await sbom.sous.versions.sbom("hello", 1, { as: "bytes" })).byteLength, bound);
});

test("an answer one byte past 32 MiB fails the call, which is not sent again: the same request would get the same answer", async () => {
  const cases: Array<[string, number, (sous: SousClient) => Promise<unknown>]> = [
    ["a JSON answer", 200, (sous) => sous.functions.get("hello")],
    ["an error", 404, (sous) => sous.functions.get("hello")],
    ["an SBOM", 200, (sous) => sous.versions.sbom("hello", 1)],
    ["a page of a log", 200, (sous) => collect(sous.logs.list("a1"))],
  ];
  for (const [what, status, call] of cases) {
    const { sous, requests } = answering(() => new Response(new Uint8Array(bound + 1).fill(0x61), { status, headers: { "content-type": "application/json" } }));
    const error = await call(sous).then(
      () => "read whole",
      (e: unknown) => e,
    );
    assert.ok(error instanceof AnswerTooLargeError && error instanceof SousError, `${what}: ${String(error)}`);
    assert.equal(error.name, "AnswerTooLargeError", what);
    assert.match(error.message, /the answer is larger than the client reads: more than 33554432 bytes$/, what);
    assert.equal(requests(), 1, what);
  }
});

test("the client stops reading an answer at 32 MiB", async () => {
  for (const call of [(sous: SousClient) => sous.versions.sbom("hello", 1), (sous: SousClient) => collect(sous.logs.list("a1"))]) {
    // 40 MiB, one MiB each time the client asks for more.
    let pulled = 0;
    let cancelled = false;
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        pulled++;
        if (pulled > 40) {
          controller.close();
        } else {
          controller.enqueue(new Uint8Array(1024 * 1024).fill(0x61));
        }
      },
      cancel() {
        cancelled = true;
      },
    });
    const { sous } = answering(() => new Response(body, { status: 200 }));
    await assert.rejects(call(sous), AnswerTooLargeError);
    // 33 MiB go past the bound; the stream may have one more ready.
    assert.ok(pulled <= 34, `the client read ${pulled} MiB`);
    assert.ok(cancelled, "the client let go of the rest");
  }
});

test("through the gateway, the client reads 32 MiB of an answer at most to tell its own error from the function's", async () => {
  // An envelope past the bound cannot be read whole: the answer is the
  // function's, which the caller reads.
  const envelope = JSON.stringify({ error: { code: "CS_NOT_FOUND", message: "a".repeat(bound) } });
  const { sous, requests } = answering(() => new Response(envelope, { status: 404, headers: { "content-type": "application/json" } }));
  const response = await sous.invocations.http("hello", "prod");
  assert.equal(response.status, 404);
  assert.equal((await response.text()).length, envelope.length);
  assert.equal(requests(), 1);
});

test("an error envelope becomes a SousApiError with its fields", async (t) => {
  const server = await serve(t, (_req, res) =>
    sendError(res, 400, "CS_VALIDATION_FAILED", "colour: is not a field of this request", {
      headers: { "x-request-id": "req_header" },
      fields: { request_id: "req_body", details: [{ field: "colour", message: "is not a field of this request" }] },
    }),
  );
  const error = await clientOf(server)
    .functions.create({ name: "hello" })
    .then(
      () => assert.fail("the call succeeded"),
      (e: unknown) => e,
    );
  assert.ok(error instanceof SousApiError);
  assert.ok(error instanceof SousError);
  assert.equal(error.name, "SousApiError");
  assert.equal(error.status, 400);
  assert.equal(error.code, "CS_VALIDATION_FAILED");
  assert.equal(error.message, "colour: is not a field of this request");
  assert.equal(error.requestId, "req_body");
  assert.deepEqual(error.details, [{ field: "colour", message: "is not a field of this request" }]);
  assert.equal(error.retryAfter, undefined);
});

test("the request id comes from X-Request-Id when the envelope has none", async (t) => {
  const server = await serve(t, (_req, res) =>
    sendJson(res, 404, { error: { code: "CS_NOT_FOUND", message: "function not found" } }, { "x-request-id": "req_h" }),
  );
  await assert.rejects(clientOf(server).functions.get("hello"), { code: "CS_NOT_FOUND", requestId: "req_h", status: 404 });
});

test("Retry-After is kept on the error, in milliseconds", async (t) => {
  const server = await serve(t, (_req, res) =>
    sendError(res, 429, "CS_RATE_LIMITED", "slow down", { headers: { "retry-after": "7" } }),
  );
  await assert.rejects(clientOf(server, { retry: { maxAttempts: 1 } }).functions.get("hello"), {
    code: "CS_RATE_LIMITED",
    retryAfter: 7000,
  });
});

test("an answer that is not an envelope, such as a proxy's HTML, is CS_INTERNAL with the start of the body", async (t) => {
  const page = `<html><body>${"Bad gateway. ".repeat(100)}</body></html>`;
  const server = await serve(t, (_req, res) => {
    res.writeHead(502, { "content-type": "text/html", "x-request-id": "req_proxy" });
    res.end(page);
  });
  const error = await clientOf(server).functions.get("hello").catch((e: unknown) => e);
  assert.ok(error instanceof SousApiError);
  assert.equal(error.status, 502);
  assert.equal(error.code, "CS_INTERNAL");
  assert.equal(error.message, page.slice(0, 512));
  assert.equal(error.requestId, "req_proxy");
});

test("the message of an answer that is not an envelope is its first 512 bytes of UTF-8, cut between characters, then trimmed, as in Go and Rust", async (t) => {
  const bodies = ["é".repeat(600), "€".repeat(300), `   ${"a".repeat(600)}`];
  let answered = 0;
  const server = await serve(t, (_req, res) => {
    res.writeHead(502, { "content-type": "text/plain; charset=utf-8" });
    res.end(bodies[answered++] ?? "");
  });
  const sous = clientOf(server);
  const messages: string[] = [];
  for (let i = 0; i < bodies.length; i++) {
    const error = await sous.functions.create({ name: "hello" }).catch((e: unknown) => e);
    assert.ok(error instanceof SousApiError);
    messages.push(error.message);
  }
  const sizes = messages.map((m) => new TextEncoder().encode(m).byteLength);
  // é is 2 bytes, so 512 end between two of them; € is 3, so the cut goes
  // back to 510; and the 3 spaces count within the 512 before the trim.
  assert.deepEqual(sizes, [512, 510, 509]);
  assert.deepEqual(messages, ["é".repeat(256), "€".repeat(170), "a".repeat(509)]);
});

test("JSON that is not an envelope, and an empty body, are CS_INTERNAL too", async (t) => {
  let answer = 0;
  const server = await serve(t, (_req, res) => {
    answer++;
    if (answer === 1) {
      sendJson(res, 500, { message: "no envelope here" });
      return;
    }
    res.writeHead(500);
    res.end();
  });
  const sous = clientOf(server);
  await assert.rejects(sous.info.get(), { code: "CS_INTERNAL", message: '{"message":"no envelope here"}' });
  await assert.rejects(sous.info.get(), { code: "CS_INTERNAL", message: "500 Internal Server Error" });
});

test("the violations of a workflow that is not deterministic are on the error", async (t) => {
  const violation = { file: "function.js", line: 12, column: 5, pattern: "Date.now", message: "use workflow time" };
  const server = await serve(t, (_req, res) =>
    sendError(res, 422, "CS_WORKFLOW_NON_DETERMINISTIC", "1 call", { fields: { violations: [violation] } }),
  );
  const error = await clientOf(server)
    .versions.publish("wf", { draft_id: "drf_1" })
    .catch((e: unknown) => e);
  assert.ok(error instanceof SousApiError);
  assert.deepEqual(error.violations, [violation]);
});

test("a server that cannot be reached is a SousNetworkError with the cause", async () => {
  const sous = clientOf({ url: await closedUrl(), requests: [] }, { retry: { maxAttempts: 1 } });
  const error = await sous.info.get().catch((e: unknown) => e);
  assert.ok(error instanceof SousNetworkError, String(error));
  assert.ok(error instanceof SousError);
  assert.ok(error.cause !== undefined);
  assert.equal(error.method, "GET");
  assert.match(error.url, /\/v1\/info$/);
});

test("a call ended by its signal rejects with the abort, not a SousError", async (t) => {
  const server = await serve(t, () => undefined);
  const controller = new AbortController();
  const call = clientOf(server).info.get({ signal: controller.signal });
  setTimeout(() => controller.abort(), 20);
  const error = await call.catch((e: unknown) => e);
  assert.ok(error instanceof Error);
  assert.equal(error.name, "AbortError");
  assert.ok(!(error instanceof SousError));
});

test("a 2xx answer whose body is not the JSON the call reads is a SousError", async (t) => {
  const server = await serve(t, (_req, res) => {
    res.writeHead(200, { "content-type": "text/html" });
    res.end("<html>a captive portal</html>");
  });
  await assert.rejects(clientOf(server).info.get(), (e: unknown) => e instanceof SousError && !(e instanceof SousApiError));
});

test("a function that ran and failed is not an error: sync returns its activation", async (t) => {
  const failed = {
    activation_id: "a1",
    status: "error",
    result: null,
    duration_ms: 3,
    error: { type: "Error", message: "boom" },
  };
  const server = await serve(t, (_req, res) => sendJson(res, 200, failed));
  const result = await clientOf(server).invocations.sync("hello", { ref: { alias: "prod" } });
  assert.deepEqual(result, failed);
});

test("a function that ran out of time is a SousApiError, and is not retried", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 504, "CS_RUNTIME_TIMEOUT", "activation a1 timed out"));
  await assert.rejects(
    clientOf(server).invocations.sync("hello", { ref: { alias: "prod" } }, { idempotencyKey: "key-12345678" }),
    { status: 504, code: "CS_RUNTIME_TIMEOUT" },
  );
  assert.equal(server.requests.length, 1);
});
