import assert from "node:assert/strict";
import type { ServerResponse } from "node:http";
import { test } from "node:test";
import { SousApiError, SousClient, SousNetworkError } from "../src/index.js";
import { backoff, resolveRetryPolicy } from "../src/retry.js";
import { clientOf, functionRecord, sendError, sendJson, serve, type Received } from "./helpers.js";

// Answers each request in turn with the next of answers, then 200 {}.
function inTurn(...answers: ((res: ServerResponse, req: Received) => void)[]) {
  let next = 0;
  return (req: Received, res: ServerResponse): void => {
    const answer = answers[next++];
    if (answer === undefined) {
      sendJson(res, 200, { function: functionRecord("hello"), aliases: [], latest_version: null });
      return;
    }
    answer(res, req);
  };
}
const unavailable = (res: ServerResponse): void => sendError(res, 503, "CS_STORAGE_UNAVAILABLE", "CefasDB is out of reach");
const limited = (res: ServerResponse): void => sendError(res, 429, "CS_RATE_LIMITED", "slow down");
// Closes the connection without an answer.
const dropped = (res: ServerResponse): void => {
  res.socket?.destroy();
};

test("a GET is retried after 503 and 429", async (t) => {
  const server = await serve(t, inTurn(unavailable, limited));
  const detail = await clientOf(server).functions.get("hello");
  assert.equal(detail.function.name, "hello");
  assert.equal(server.requests.length, 3);
});

test("PUT and DELETE are retried", async (t) => {
  const server = await serve(t, inTurn(unavailable, unavailable));
  const sous = clientOf(server);
  await sous.aliases.set("hello", "prod", 3);
  assert.deepEqual(
    server.requests.map((r) => r.method),
    ["PUT", "PUT", "PUT"],
  );
  const again = await serve(t, inTurn(limited, (res) => {
    res.writeHead(204);
    res.end();
  }));
  await clientOf(again).functions.delete("hello");
  assert.deepEqual(
    again.requests.map((r) => r.method),
    ["DELETE", "DELETE"],
  );
});

test("a POST without an Idempotency-Key is not retried", async (t) => {
  const server = await serve(t, inTurn(unavailable));
  await assert.rejects(clientOf(server).functions.create({ name: "hello" }), { status: 503 });
  assert.equal(server.requests.length, 1);
});

test("a POST with an Idempotency-Key is retried, with the same key each time", async (t) => {
  const server = await serve(t, inTurn(unavailable, limited, (res) => sendJson(res, 201, functionRecord("hello"))));
  const record = await clientOf(server).functions.create({ name: "hello" }, { idempotencyKey: "create-hello-1" });
  assert.equal(record.name, "hello");
  assert.deepEqual(
    server.requests.map((r) => r.headers["idempotency-key"]),
    ["create-hello-1", "create-hello-1", "create-hello-1"],
  );
});

test("500 and 504 are never retried", async (t) => {
  for (const status of [500, 504]) {
    const server = await serve(t, (_req, res) => sendError(res, status, "CS_INTERNAL", "no"));
    await assert.rejects(clientOf(server).functions.get("hello"), { status });
    assert.equal(server.requests.length, 1, `status ${status}`);
  }
});

test("the policy makes 3 attempts in all by default, and then the last answer is the error", async (t) => {
  const server = await serve(t, (_req, res) => unavailable(res));
  const error = await clientOf(server)
    .functions.get("hello")
    .catch((e: unknown) => e);
  assert.ok(error instanceof SousApiError);
  assert.equal(error.code, "CS_STORAGE_UNAVAILABLE");
  assert.equal(server.requests.length, 3);
});

test("a policy of 1 attempt turns retries off", async (t) => {
  const server = await serve(t, (_req, res) => unavailable(res));
  await assert.rejects(clientOf(server, { retry: { maxAttempts: 1 } }).functions.get("hello"), { status: 503 });
  assert.equal(server.requests.length, 1);
});

test("Retry-After is waited for before the next attempt", async (t) => {
  const server = await serve(
    t,
    inTurn((res) => sendError(res, 429, "CS_TENANT_INFLIGHT_LIMIT", "full", { headers: { "retry-after": "1" } })),
  );
  const started = Date.now();
  await clientOf(server).functions.get("hello");
  assert.ok(Date.now() - started >= 950, `retried after ${Date.now() - started} ms`);
  assert.equal(server.requests.length, 2);
});

test("a signal ends the wait for Retry-After", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 503, "CS_INVOKER_UNAVAILABLE", "no", { headers: { "retry-after": "30" } }));
  const started = Date.now();
  await assert.rejects(clientOf(server).functions.get("hello", { signal: AbortSignal.timeout(50) }), { name: "TimeoutError" });
  assert.ok(Date.now() - started < 5000);
  assert.equal(server.requests.length, 1);
});

test("a network failure before any answer is retried when the call may be repeated", async (t) => {
  const server = await serve(t, inTurn(dropped));
  await clientOf(server).functions.get("hello");
  assert.equal(server.requests.length, 2);
});

test("a network failure of a POST without a key is not retried", async (t) => {
  const server = await serve(t, inTurn(dropped));
  await assert.rejects(clientOf(server).functions.create({ name: "hello" }), SousNetworkError);
  assert.equal(server.requests.length, 1);
});

test("a policy that is not a whole number of attempts from 1 on is refused", () => {
  assert.throws(() => new SousClient({ baseUrl: "http://localhost:8080", tenant: "acme", retry: { maxAttempts: 0 } }), RangeError);
  assert.throws(() => resolveRetryPolicy({ maxAttempts: 1.5 }), RangeError);
});

test("the backoff grows exponentially up to its ceiling, with jitter", () => {
  const policy = resolveRetryPolicy({ initialBackoffMs: 100, maxBackoffMs: 1000 });
  assert.equal(backoff(policy, 1, () => 0), 50);
  assert.equal(backoff(policy, 1, () => 1), 100);
  assert.equal(backoff(policy, 3, () => 1), 400);
  assert.equal(backoff(policy, 10, () => 1), 1000);
  assert.equal(backoff(policy, 10, () => 0), 500);
});
