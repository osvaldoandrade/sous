import assert from "node:assert/strict";
import type { ServerResponse } from "node:http";
import { test } from "node:test";
import { SousApiError, SousClient, SousNetworkError } from "../src/index.js";
import { parseRetryAfter } from "../src/errors.js";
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

// Deno's fetch sends a request again on its own, unless its body is a stream.
// That it then does not is checked on Deno itself, by runtimes/client.mjs.
test("on Deno, a call that must not be repeated is sent as a stream, and arrives whole", async (t) => {
  Object.defineProperty(globalThis, "Deno", { value: {}, configurable: true });
  t.after(() => Reflect.deleteProperty(globalThis, "Deno"));
  const server = await serve(t, (_req, res) => sendJson(res, 200, {}));
  const streamed: boolean[] = [];
  const sous = clientOf(server, {
    fetch: (input, init) => {
      streamed.push(init?.body instanceof ReadableStream);
      return fetch(input, init);
    },
  });
  await sous.functions.create({ name: "hello" });
  await sous.signingKeys.rotate();
  await sous.invocations.http("hello", "prod", { method: "POST", body: "olá" });
  await sous.invocations.http("hello", "prod", { method: "POST", body: "a,b", headers: { "content-type": "text/csv" } });
  await sous.functions.create({ name: "hello" }, { idempotencyKey: "create-hello-1" });
  await sous.functions.get("hello");
  assert.deepEqual(streamed, [true, true, true, true, false, false]);
  assert.deepEqual(
    server.requests.map((r) => [r.body.toString("utf8"), r.headers["content-type"]]),
    [
      ['{"name":"hello"}', "application/json"],
      ["", undefined],
      ["olá", "text/plain;charset=UTF-8"],
      ["a,b", "text/csv"],
      ['{"name":"hello"}', "application/json"],
      ["", undefined],
    ],
  );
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

test("an empty Idempotency-Key is none: a POST is sent once, without the header", async (t) => {
  // The server takes an empty key for none, so a retry could do the work twice.
  for (const idempotencyKey of ["", "  "]) {
    for (const answer of [unavailable, dropped]) {
      const server = await serve(t, (_req, res) => answer(res));
      const sous = clientOf(server);
      await assert.rejects(sous.functions.create({ name: "hello" }, { idempotencyKey }));
      await assert.rejects(sous.invocations.http("hello", "prod", { method: "POST", body: "x", idempotencyKey }));
      assert.deepEqual(
        server.requests.map((r) => [r.method, r.headers["idempotency-key"]]),
        [["POST", undefined], ["POST", undefined]],
      );
    }
  }
});

test("an empty Idempotency-Key leaves a PUT of the control plane as repeatable as it is", async (t) => {
  const server = await serve(t, inTurn(unavailable));
  await clientOf(server).aliases.set("hello", "prod", 3, { idempotencyKey: "" });
  assert.deepEqual(
    server.requests.map((r) => [r.method, r.headers["idempotency-key"]]),
    [["PUT", undefined], ["PUT", undefined]],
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
  await clientOf(server, { retry: { initialBackoffMs: 1, maxBackoffMs: 2000 } }).functions.get("hello");
  assert.ok(Date.now() - started >= 950, `retried after ${Date.now() - started} ms`);
  assert.equal(server.requests.length, 2);
});

test("a Retry-After of 0, or of a time that has passed, is as none: the backoff of the policy", async (t) => {
  const now = Date.parse("2026-12-21T10:00:00Z");
  const cases: [string | null, number | undefined][] = [
    ["3", 3000],
    ["Mon, 21 Dec 2026 10:00:02 GMT", 2000],
    ["0", undefined],
    [" 0 ", undefined],
    ["Mon, 21 Dec 2026 10:00:00 GMT", undefined],
    ["Mon, 21 Dec 2026 09:59:00 GMT", undefined],
    ["soon", undefined],
    ["-1", undefined],
    [null, undefined],
  ];
  for (const [header, want] of cases) {
    assert.equal(parseRetryAfter(header, now), want, `Retry-After: ${String(header)}`);
  }
  // The call is not sent again at once: it waits as it does without the header.
  const server = await serve(
    t,
    inTurn((res) => sendError(res, 503, "CS_STORAGE_UNAVAILABLE", "CefasDB is out of reach", { headers: { "retry-after": "0" } })),
  );
  const started = Date.now();
  await clientOf(server, { retry: { initialBackoffMs: 300, maxBackoffMs: 300 } }).functions.get("hello");
  assert.ok(Date.now() - started >= 140, `retried after ${Date.now() - started} ms`);
  assert.equal(server.requests.length, 2);
});

test("Retry-After is whole seconds in digits alone or an IMF-fixdate, read strictly: anything else is as none", async (t) => {
  // A Monday.
  const now = Date.parse("2026-12-21T10:00:00Z");
  const cases: [string, number | undefined][] = [
    ["3", 3000],
    ["0003", 3000],
    ["Mon, 21 Dec 2026 10:00:05 GMT", 5000],
    ["Fri, 01 Jan 2027 00:00:00 GMT", 86_400_000],
    // Not digits alone.
    ["+3", undefined],
    ["3.5", undefined],
    ["3e2", undefined],
    ["1 2", undefined],
    [" 3", undefined],
    ["3 ", undefined],
    ["٣", undefined],
    // Dates of other forms, which Date.parse reads.
    ["Monday, 21-Dec-26 10:00:05 GMT", undefined],
    ["Mon Dec 21 10:00:05 2026", undefined],
    ["2026-12-21T10:00:05Z", undefined],
    ["mon, 21 Dec 2026 10:00:05 GMT", undefined],
    ["Mon, 21 DEC 2026 10:00:05 GMT", undefined],
    ["Mon, 21 Dec 2026 10:00:05 UTC", undefined],
    ["Mon, 21 Dec 2026 10:00:05 +0000", undefined],
    ["Mon, 21 Dec 2026 10:00:05", undefined],
    ["Mon,21 Dec 2026 10:00:05 GMT", undefined],
    ["Mon, 21 Dec 26 10:00:05 GMT", undefined],
    ["Mon, 21 Dec 2026 10:0:05 GMT", undefined],
    // Dates that do not exist: another weekday, a day the month lacks, an hour or a second past its range.
    ["Tue, 21 Dec 2026 10:00:05 GMT", undefined],
    ["Wed, 31 Feb 2027 10:00:05 GMT", undefined],
    ["Mon, 21 Dec 2026 24:00:00 GMT", undefined],
    ["Mon, 21 Dec 2026 10:00:60 GMT", undefined],
  ];
  for (const [header, want] of cases) {
    assert.equal(parseRetryAfter(header, now), want, `Retry-After: ${header}`);
  }
  // A date that Date.parse reads, in the future, is as no header: the call is
  // sent again after its backoff, of a few milliseconds here.
  const later = new Date(Date.now() + 20_000).toISOString();
  const server = await serve(
    t,
    inTurn((res) => sendError(res, 503, "CS_STORAGE_UNAVAILABLE", "CefasDB is out of reach", { headers: { "retry-after": later } })),
  );
  await clientOf(server).functions.get("hello");
  assert.equal(server.requests.length, 2);
});

test("a Retry-After of more than a day is a day, as in the Go SDK", async (t) => {
  const now = Date.parse("2026-12-21T10:00:00Z");
  assert.equal(parseRetryAfter("86400", now), 86_400_000);
  assert.equal(parseRetryAfter("86401", now), 86_400_000);
  assert.equal(parseRetryAfter("99999999999999999999999", now), 86_400_000);
  assert.equal(parseRetryAfter("Tue, 22 Dec 2026 10:00:01 GMT", now), 86_400_000);
  const server = await serve(t, (_req, res) => sendError(res, 429, "CS_RATE_LIMITED", "slow down", { headers: { "retry-after": "90000" } }));
  await assert.rejects(clientOf(server).functions.get("hello"), { status: 429, retryAfter: 86_400_000 });
  assert.equal(server.requests.length, 1);
});

test("a Retry-After longer than maxBackoffMs is not waited for: the error carries it", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 429, "CS_RATE_LIMITED", "slow down", { headers: { "retry-after": "2" } }));
  const started = Date.now();
  await assert.rejects(clientOf(server, { retry: { initialBackoffMs: 1, maxBackoffMs: 1000 } }).functions.get("hello"), {
    status: 429,
    retryAfter: 2000,
  });
  assert.ok(Date.now() - started < 900, `answered after ${Date.now() - started} ms`);
  assert.equal(server.requests.length, 1);
});

test("the longest wait is 30 s by default, as in the Go SDK", async (t) => {
  assert.equal(resolveRetryPolicy(undefined).maxBackoffMs, 30_000);
  const server = await serve(t, (_req, res) => sendError(res, 503, "CS_INVOKER_UNAVAILABLE", "no", { headers: { "retry-after": "31" } }));
  const sous = new SousClient({ baseUrl: server.url, tenant: "acme" });
  await assert.rejects(sous.functions.get("hello"), { status: 503, retryAfter: 31_000 });
  assert.equal(server.requests.length, 1);
});

test("a signal ends the wait for Retry-After at once", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 503, "CS_INVOKER_UNAVAILABLE", "no", { headers: { "retry-after": "30" } }));
  const started = Date.now();
  const sous = clientOf(server, { retry: { initialBackoffMs: 1, maxBackoffMs: 60_000 } });
  await assert.rejects(sous.functions.get("hello", { signal: AbortSignal.timeout(50) }), { name: "TimeoutError" });
  assert.ok(Date.now() - started < 1000, `stopped after ${Date.now() - started} ms`);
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

test("a policy of 0 attempts is the default of 3, as in the Go SDK", async (t) => {
  assert.equal(resolveRetryPolicy({ maxAttempts: 0 }).maxAttempts, 3);
  const server = await serve(t, (_req, res) => unavailable(res));
  const sous = clientOf(server, { retry: { maxAttempts: 0, initialBackoffMs: 1, maxBackoffMs: 4 } });
  await assert.rejects(sous.functions.get("hello"), { status: 503 });
  assert.equal(server.requests.length, 3);
});

test("a policy of a negative or fractional number of attempts is refused", () => {
  for (const maxAttempts of [-1, 1.5, Number.NaN]) {
    assert.throws(() => new SousClient({ baseUrl: "http://localhost:8080", tenant: "acme", retry: { maxAttempts } }), RangeError, String(maxAttempts));
  }
});

test("the backoff grows exponentially up to its ceiling, with jitter", () => {
  const policy = resolveRetryPolicy({ initialBackoffMs: 100, maxBackoffMs: 1000 });
  assert.equal(backoff(policy, 1, () => 0), 50);
  assert.equal(backoff(policy, 1, () => 1), 100);
  assert.equal(backoff(policy, 3, () => 1), 400);
  assert.equal(backoff(policy, 10, () => 1), 1000);
  assert.equal(backoff(policy, 10, () => 0), 500);
});

test("any call with an Idempotency-Key is retried, whatever its method, through the gateway too", async (t) => {
  const server = await serve(t, inTurn(limited, unavailable, (res) => sendJson(res, 200, {})));
  const response = await clientOf(server).invocations.http("hello", "prod", { method: "PATCH", body: "x", idempotencyKey: "patch-key-1" });
  assert.equal(response.status, 200);
  assert.equal(server.requests.length, 3);
});

test("through the gateway, a call without a key is retried only for GET and HEAD", async (t) => {
  const server = await serve(t, (_req, res) => unavailable(res));
  const sous = clientOf(server);
  for (const method of ["PUT", "DELETE", "POST", "PATCH"]) {
    await assert.rejects(sous.invocations.http("hello", "prod", { method }), { status: 503 });
  }
  assert.equal(server.requests.length, 4);
  await assert.rejects(sous.invocations.http("hello", "prod"), { status: 503 });
  assert.equal(server.requests.length, 4 + 3);
});

test("through the gateway, a HEAD is retried after a network failure alone", async (t) => {
  // The gateway refuses in its envelope, but the answer to a HEAD has no
  // body: its 429 or 503 cannot be told from the function's.
  const refusing = await serve(t, (_req, res) => unavailable(res));
  const sous = clientOf(refusing);
  const head = await sous.invocations.http("hello", "prod", { method: "HEAD" });
  assert.equal(head.status, 503);
  assert.equal(refusing.requests.length, 1);
  const keyed = await sous.invocations.http("hello", "prod", { method: "HEAD", idempotencyKey: "head-key-1" });
  assert.equal(keyed.status, 503);
  assert.equal(refusing.requests.length, 2);

  const dropping = await serve(t, inTurn(dropped, (res) => {
    res.writeHead(200);
    res.end();
  }));
  const answer = await clientOf(dropping).invocations.http("hello", "prod", { method: "HEAD" });
  assert.equal(answer.status, 200);
  assert.deepEqual(
    dropping.requests.map((r) => r.method),
    ["HEAD", "HEAD"],
  );
});

test("through the gateway, the function's own 429 or 503 is its answer, never retried", async (t) => {
  const server = await serve(t, (_req, res) => {
    res.writeHead(503, { "content-type": "text/plain", "retry-after": "0" });
    res.end("the function is busy");
  });
  const response = await clientOf(server).invocations.http("hello", "prod");
  assert.equal(response.status, 503);
  assert.equal(await response.text(), "the function is busy");
  assert.equal(server.requests.length, 1);
});

test("a rotation of a signing key is never retried", async (t) => {
  const server = await serve(t, inTurn(unavailable));
  await assert.rejects(clientOf(server).signingKeys.rotate(), { status: 503 });
  assert.equal(server.requests.length, 1);
  const dropping = await serve(t, inTurn(dropped));
  await assert.rejects(clientOf(dropping).signingKeys.rotate(), SousNetworkError);
  assert.equal(dropping.requests.length, 1);
});
