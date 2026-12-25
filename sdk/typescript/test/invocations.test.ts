import assert from "node:assert/strict";
import { test } from "node:test";
import { SousApiError, StaticTokenSource, type TokenSource } from "../src/index.js";
import { activation, clientOf, sendError, sendJson, serve } from "./helpers.js";

test("sync runs the function with mode sync and returns its result", async (t) => {
  const result = { activation_id: "a1", status: "success", result: { statusCode: 200, body: "ok" }, duration_ms: 4, error: null };
  const server = await serve(t, (_req, res) => sendJson(res, 200, result));
  const answer = await clientOf(server).invocations.sync("hello", { ref: { alias: "prod" }, event: { x: 1 } }, { idempotencyKey: "run-hello-1" });
  assert.deepEqual(answer, result);
  const sent = server.requests[0];
  assert.equal(sent?.method, "POST");
  assert.equal(sent?.path, "/v1/tenants/acme/namespaces/default/functions/hello:invoke");
  assert.equal(sent?.headers["content-type"], "application/json");
  assert.equal(sent?.headers["idempotency-key"], "run-hello-1");
  assert.deepEqual(sent?.json(), { ref: { alias: "prod" }, event: { x: 1 }, mode: "sync" });
});

test("async queues the run and answers the activation at once", async (t) => {
  const server = await serve(t, (_req, res) =>
    sendJson(res, 202, { activation_id: "a2", status: "queued" }, { location: "/v1/tenants/acme/activations/a2" }),
  );
  const queued = await clientOf(server).invocations.async("hello", { ref: { version: 3 } });
  assert.deepEqual(queued, { activation_id: "a2", status: "queued" });
  assert.deepEqual(server.requests[0]?.json(), { ref: { version: 3 }, mode: "async" });
});

test("wait asks again with ?wait= until the activation is final", async (t) => {
  const states = ["queued", "running", "success"];
  const server = await serve(t, (_req, res) => sendJson(res, 200, activation("a3", states[server.requests.length - 1] ?? "success")));
  const done = await clientOf(server).invocations.wait("a3");
  assert.equal(done.status, "success");
  assert.equal(server.requests.length, 3);
  for (const received of server.requests) {
    assert.equal(received.url, "/v1/tenants/acme/activations/a3?wait=60s");
  }
});

test("a wait of seconds that are not whole is sent in milliseconds, as Rust sends it: the server reads whole seconds or a duration", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, activation("a3", "success")));
  const sous = clientOf(server);
  for (const wait of [0.5, 1.5, 0.0001, 2.25, 2, 0, "30s", "1500ms"]) {
    await sous.activations.get("a3", { wait });
  }
  assert.deepEqual(
    server.requests.map((r) => r.query.get("wait")),
    ["500ms", "1500ms", "1ms", "2250ms", "2", "0", "30s", "1500ms"],
  );
});

test("wait returns an activation that ended in error or timeout as it is", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, activation("a4", "timeout")));
  assert.equal((await clientOf(server).invocations.wait("a4")).status, "timeout");
});

test("the signal ends a wait", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, activation("a5", "running")));
  await assert.rejects(clientOf(server).invocations.wait("a5", { signal: AbortSignal.timeout(150) }), { name: "TimeoutError" });
});

test("http sends any method, subpath, query, header and body to the gateway", async (t) => {
  const gateway = await serve(t, (_req, res) => {
    res.writeHead(201, { "content-type": "text/plain", "x-cs-idempotency-replay": "1" });
    res.end("created");
  });
  const control = await serve(t, (_req, res) => sendJson(res, 500, {}));
  const sous = clientOf(control, { gatewayUrl: `${gateway.url}/`, tokenSource: new StaticTokenSource("tok") });
  const response = await sous.invocations.http("hello", 7, {
    method: "patch",
    path: "users/42",
    query: new URLSearchParams({ q: "x" }),
    headers: { "content-type": "application/octet-stream", "x-trace": "t1" },
    body: new Uint8Array([0, 1, 2, 255]),
    idempotencyKey: "web-key-0001",
  });
  assert.equal(response.status, 201);
  assert.equal(await response.text(), "created");
  assert.equal(response.headers.get("x-cs-idempotency-replay"), "1");
  assert.equal(control.requests.length, 0);
  const sent = gateway.requests[0];
  assert.equal(sent?.method, "PATCH");
  assert.equal(sent?.url, "/v1/web/acme/default/hello/7/users/42?q=x");
  assert.equal(sent?.headers.authorization, "Bearer tok");
  assert.equal(sent?.headers["x-trace"], "t1");
  assert.equal(sent?.headers["idempotency-key"], "web-key-0001");
  assert.deepEqual([...(sent?.body ?? [])], [0, 1, 2, 255]);
});

test("http returns the answer of the function whatever its status", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 404, { error: "no such user" }));
  const response = await clientOf(server).invocations.http("hello", "prod", { path: "users/9" });
  assert.equal(response.status, 404);
  assert.deepEqual(await response.json(), { error: "no such user" });
});

test("http throws the errors of the gateway itself", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 403, "CS_AUTHZ_ROLE_MISSING", "the caller holds none of the roles"));
  const error = await clientOf(server)
    .invocations.http("hello", "prod")
    .catch((e: unknown) => e);
  assert.ok(error instanceof SousApiError);
  assert.equal(error.status, 403);
  assert.equal(error.code, "CS_AUTHZ_ROLE_MISSING");
});

test("http returns an answer marked as the function's as it is, even in the error envelope", async (t) => {
  for (const status of [400, 401, 429, 500, 503]) {
    const server = await serve(t, (_req, res) =>
      sendError(res, status, "CS_RATE_LIMITED", "from the function", { headers: { "x-cs-answer-from": "function", "retry-after": "0" } }),
    );
    const refused: string[] = [];
    const tokenSource: TokenSource = {
      token: async (options) => {
        if (options?.refused !== undefined) {
          refused.push(options.refused);
          return "new";
        }
        return "old";
      },
    };
    const response = await clientOf(server, { tokenSource }).invocations.http("hello", "prod", { idempotencyKey: "web-key-0001" });
    assert.equal(response.status, status);
    const body = (await response.json()) as { error: { message: string } };
    assert.equal(body.error.message, "from the function");
    assert.equal(server.requests.length, 1, `${status} is not repeated`);
    assert.deepEqual(refused, [], `${status} renews no token`);
  }
});

test("without the mark, an answer is the gateway's own only in its envelope: 400 or more, JSON, a CS_ code", async (t) => {
  const envelope = JSON.stringify({ error: { code: "CS_AUTHN_EXPIRED_TOKEN", message: "expired" } });
  const cases: { name: string; status: number; contentType?: string; body: string; gateways: boolean }[] = [
    { name: "the envelope of the gateway", status: 401, contentType: "application/json", body: envelope, gateways: true },
    { name: "with a charset", status: 401, contentType: "application/json; charset=utf-8", body: envelope, gateways: true },
    { name: "a JSON type by its suffix, in any case", status: 401, contentType: "Application/Problem+JSON", body: envelope, gateways: true },
    { name: "the envelope as text", status: 401, contentType: "text/plain; charset=utf-8", body: envelope, gateways: false },
    { name: "the envelope without a content type", status: 401, body: envelope, gateways: false },
    { name: "a status below 400", status: 302, contentType: "application/json", body: envelope, gateways: false },
    {
      name: "a code that is not of Sous",
      status: 401,
      contentType: "application/json",
      body: JSON.stringify({ error: { code: "MINE", message: "my own" } }),
      gateways: false,
    },
    {
      name: "a body that is no envelope",
      status: 401,
      contentType: "application/json",
      body: JSON.stringify({ error: "log in to this app" }),
      gateways: false,
    },
  ];
  for (const c of cases) {
    const server = await serve(t, (_req, res) => {
      res.writeHead(c.status, c.contentType === undefined ? {} : { "content-type": c.contentType });
      res.end(c.body);
    });
    const refused: string[] = [];
    const tokenSource: TokenSource = {
      token: async (request) => {
        if (request?.refused !== undefined) {
          refused.push(request.refused);
          return "new";
        }
        return "old";
      },
    };
    const outcome = await clientOf(server, { tokenSource })
      .invocations.http("hello", "prod", { method: "POST", body: "{}" })
      .catch((e: unknown) => e);
    if (c.gateways) {
      // The gateway's own 401 renews the token once, and the request is sent once more.
      assert.ok(outcome instanceof SousApiError, c.name);
      assert.equal(outcome.code, "CS_AUTHN_EXPIRED_TOKEN", c.name);
      assert.equal(server.requests.length, 2, c.name);
      assert.deepEqual(refused, ["old"], c.name);
      continue;
    }
    // The function's answer is no error, and no reason to renew a token or to send the request again.
    assert.ok(outcome instanceof Response, `${c.name}: ${String(outcome)}`);
    assert.equal(outcome.status, c.status, c.name);
    assert.equal(await outcome.text(), c.body, c.name);
    assert.equal(server.requests.length, 1, c.name);
    assert.deepEqual(refused, [], c.name);
  }
});

test("the control plane's errors are errors whatever the mark of the gateway says", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 404, "CS_NOT_FOUND", "no", { headers: { "x-cs-answer-from": "function" } }));
  await assert.rejects(clientOf(server).functions.get("hello"), { code: "CS_NOT_FOUND" });
});

test("http refuses a body on a GET or HEAD before sending anything", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, {}));
  const sous = clientOf(server);
  await assert.rejects(sous.invocations.http("hello", "prod", { body: "x" }), TypeError);
  await assert.rejects(sous.invocations.http("hello", "prod", { method: "head", body: "x" }), TypeError);
  assert.equal(server.requests.length, 0);
});

test("http follows the retry rules: a GET is retried, a POST without a key is not", async (t) => {
  let calls = 0;
  const server = await serve(t, (_req, res) => {
    calls++;
    if (calls === 1) {
      sendError(res, 429, "CS_RATE_LIMITED", "slow", { headers: { "retry-after": "0" } });
      return;
    }
    if (calls === 3) {
      sendError(res, 503, "CS_INVOKER_UNAVAILABLE", "no invoker");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });
  const sous = clientOf(server);
  assert.equal((await sous.invocations.http("hello", "prod")).status, 200);
  await assert.rejects(sous.invocations.http("hello", "prod", { method: "POST", body: "x" }), { status: 503 });
  assert.equal(calls, 3);
});
