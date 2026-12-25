import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import type { Scenario } from "../conformance/format.js";
import { runScenario, type RunContext } from "../conformance/runner.js";
import { SousClient, StaticTokenSource } from "../src/index.js";
import { everyFunction, fns, functionRecord, sendError, sendJson, serve, type TestServer } from "./helpers.js";

// The fixtures of the suite, as the runner reads them.
const fixturesDir = fileURLToPath(new URL("../../../conformance/fixtures", import.meta.url));

// A run against the server, with a client per principal whose token names it.
function contextOf(server: TestServer, gateway?: TestServer): RunContext {
  const client = (tenant: string, token: string): SousClient =>
    new SousClient({
      baseUrl: server.url,
      gatewayUrl: gateway?.url,
      tenant,
      tokenSource: new StaticTokenSource(token),
      retry: { initialBackoffMs: 1, maxBackoffMs: 2 },
    });
  return {
    clients: {
      default: client("acme", "default-token"),
      reader: client("acme", "reader-token"),
      throttled: client("slow", "throttled-token"),
      admin: client("admin-dev", "admin-token"),
    },
    env: { tenant: "acme", other_tenant: "globex", throttled_tenant: "slow", admin_tenant: "admin-dev" },
    fixturesDir,
    runToken: () => "abc12345",
  };
}

function scenario(fields: Partial<Scenario> & Pick<Scenario, "steps">): Scenario {
  return { name: "unit", description: "a scenario of the unit tests", ...fields };
}

test("vars, saves and templates carry values from step to step", async (t) => {
  const server = await serve(t, (req, res) =>
    req.method === "POST"
      ? sendJson(res, 201, functionRecord((req.json() as { name: string }).name))
      : sendJson(res, 200, { function: functionRecord(req.path.split("/").pop() ?? ""), aliases: [], latest_version: null }),
  );
  const fine = await runScenario(
    scenario({
      vars: { fn: "conf-${run}-${env.tenant}" },
      steps: [
        { call: "functions.create", args: { body: { name: "${fn}" } }, save: { made: "name" } },
        { name: "read it back", call: "functions.get", args: { function: "${made}" }, expect: { result: { function: { name: "${fn}" } } } },
      ],
    }),
    contextOf(server),
  );
  assert.deepEqual(fine, { name: "unit", passed: true, problems: [] });
  assert.deepEqual(server.requests[0]?.json(), { name: "conf-abc12345-acme" });
  assert.equal(server.requests[1]?.path, `${fns}/conf-abc12345-acme`);
});

test("a step that names a variable no step saved fails, unsent", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, {}));
  const report = await runScenario(scenario({ steps: [{ call: "functions.get", args: { function: "${later}" } }] }), contextOf(server));
  assert.equal(report.passed, false);
  assert.match(report.problems[0] ?? "", /step 1 \(functions\.get\): MissingVariableError: \$\{later\} has no value/);
  assert.equal(server.requests.length, 0);
});

test("a step acts as its principal, for its tenant, in its namespace or the scenario's", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { items: [], next_cursor: "" }));
  const report = await runScenario(
    scenario({
      namespace: "ns-${run}",
      steps: [
        { call: "functions.listPage" },
        { call: "functions.listPage", as: "reader", tenant: "${env.other_tenant}" },
        { call: "functions.listPage", as: "throttled", namespace: "own" },
        { call: "functions.listPage", as: "admin", tenant: "${env.admin_tenant}" },
      ],
    }),
    contextOf(server),
  );
  assert.ok(report.passed, report.problems.join("; "));
  assert.deepEqual(
    server.requests.map((r) => `${r.headers.authorization} ${r.path}`),
    [
      "Bearer default-token /v1/tenants/acme/namespaces/ns-abc12345/functions",
      "Bearer reader-token /v1/tenants/globex/namespaces/ns-abc12345/functions",
      "Bearer throttled-token /v1/tenants/slow/namespaces/own/functions",
      "Bearer admin-token /v1/tenants/admin-dev/namespaces/ns-abc12345/functions",
    ],
  );
});

test("an expected error is met by its status, code and Retry-After", async (t) => {
  const server = await serve(t, (req, res) =>
    req.path.endsWith(":invoke")
      ? sendError(res, 429, "CS_RATE_LIMITED", "slow down", { headers: { "retry-after": "2" } })
      : sendError(res, 409, "CS_ALREADY_EXISTS", "taken"),
  );
  const ctx = contextOf(server);
  const ok = await runScenario(
    scenario({
      steps: [
        { call: "functions.create", args: { body: { name: "x" } }, expect: { error: { status: 409, code: "CS_ALREADY_EXISTS", retry_after: "absent" } } },
        { call: "invocations.sync", args: { function: "x", body: { ref: { alias: "live" } } }, expect: { error: { status: 429, retry_after: "present" } } },
      ],
    }),
    ctx,
  );
  assert.ok(ok.passed, ok.problems.join("; "));
  const wrong = await runScenario(
    scenario({ steps: [{ call: "functions.create", args: { body: { name: "x" } }, expect: { error: { status: 409, code: "CS_NOT_FOUND" } } }] }),
    ctx,
  );
  assert.equal(wrong.passed, false);
  assert.match(wrong.problems[0] ?? "", /expected the API error \{"status":409,"code":"CS_NOT_FOUND"\}; got the API error 409 CS_ALREADY_EXISTS/);
  const notAResult = await runScenario(scenario({ steps: [{ call: "functions.create", args: { body: { name: "x" } } }] }), ctx);
  assert.match(notAResult.problems[0] ?? "", /expected a result; got the API error 409/);
});

test("eventually tries again, interval_ms after each attempt, until the outcome meets the expectation", async (t) => {
  let calls = 0;
  const server = await serve(t, (_req, res) => {
    calls++;
    if (calls < 3) {
      sendError(res, 404, "CS_NOT_FOUND", "not yet");
      return;
    }
    sendJson(res, 200, { chunks: ["done"], cursor: "1", next_cursor: "", truncated: false });
  });
  const started = Date.now();
  const report = await runScenario(
    scenario({
      steps: [
        {
          call: "logs.listPage",
          args: { activation_id: "a1" },
          eventually: { timeout_ms: 5000, interval_ms: 50 },
          expect: { result: { chunks: [{ $contains: "done" }] } },
        },
      ],
    }),
    contextOf(server),
  );
  assert.ok(report.passed, report.problems.join("; "));
  assert.equal(calls, 3);
  assert.ok(Date.now() - started >= 100);
});

test("eventually gives up after timeout_ms with the outcome of the last attempt", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 404, "CS_NOT_FOUND", "never"));
  const report = await runScenario(
    scenario({
      steps: [{ call: "activations.get", args: { activation_id: "a1" }, eventually: { timeout_ms: 120, interval_ms: 20 }, expect: { result: { status: "success" } } }],
    }),
    contextOf(server),
  );
  assert.equal(report.passed, false);
  assert.match(report.problems[0] ?? "", /expected a result; got the API error 404 CS_NOT_FOUND/);
  assert.ok(server.requests.length >= 3, `${server.requests.length} attempts`);
});

test("an attempt that takes longer than timeout_ms is a failure", async (t) => {
  const server = await serve(t, () => undefined);
  const report = await runScenario(scenario({ steps: [{ call: "info.get", timeout_ms: 50 }] }), contextOf(server));
  assert.equal(report.passed, false);
  assert.match(report.problems[0] ?? "", /a failure: the attempt took longer than 50 ms/);
});

test("the cleanup runs whatever happened, passes on 404, and skips what names a variable no step saved", async (t) => {
  const server = await serve(t, (req, res) => {
    if (req.method === "DELETE") {
      sendError(res, 404, "CS_NOT_FOUND", "gone already");
      return;
    }
    sendError(res, 500, "CS_INTERNAL", "boom");
  });
  const report = await runScenario(
    scenario({
      steps: [{ call: "functions.create", args: { body: { name: "x" } }, save: { fn: "name" } }],
      cleanup: [{ call: "functions.delete", args: { function: "${fn}" } }, { call: "functions.delete", args: { function: "fixed" } }],
    }),
    contextOf(server),
  );
  assert.equal(report.passed, false);
  assert.equal(report.problems.length, 1, report.problems.join("; "));
  assert.match(report.problems[0] ?? "", /^step 1 \(functions\.create\)/);
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    [`POST ${fns}`, `DELETE ${fns}/fixed`],
  );
});

test("a cleanup step that fails fails a scenario whose steps passed", async (t) => {
  const server = await serve(t, (req, res) =>
    req.method === "DELETE" ? sendError(res, 403, "CS_AUTHZ_DENIED", "no") : sendJson(res, 200, { status: "ok" }),
  );
  const report = await runScenario(
    scenario({ steps: [{ call: "health.live" }], cleanup: [{ call: "functions.delete", args: { function: "x" } }] }),
    contextOf(server),
  );
  assert.equal(report.passed, false);
  assert.match(report.problems[0] ?? "", /^cleanup 1 \(functions\.delete\): the API error 403 CS_AUTHZ_DENIED/);
});

test("the generators make the files of a draft, which the SDK sends as they were made", async (t) => {
  const server = await serve(t, (req, res) =>
    req.path === "/v1/info"
      ? sendJson(res, 200, { limits: { max_bundle_bytes: 5 } })
      : sendJson(res, 200, { draft_id: "drf_1", sha256: "s", size_bytes: 1, expires_at_ms: 1 }),
  );
  const report = await runScenario(
    scenario({
      steps: [
        { call: "info.get", save: { max: "limits.max_bundle_bytes" } },
        { call: "functions.uploadDraft", args: { function: "big", body: { files: { "function.js": { $base64_fill: { bytes: "${max}", plus: 1 } } } } } },
        { call: "functions.uploadDraft", args: { function: "hello", body: { files: { $fixture_files: "hello" } } } },
      ],
    }),
    contextOf(server),
  );
  assert.ok(report.passed, report.problems.join("; "));
  assert.deepEqual(server.requests[1]?.json(), { files: { "function.js": Buffer.alloc(6, "a").toString("base64") } });
  const hello = (server.requests[2]?.json() as { files: Record<string, string> }).files;
  assert.deepEqual(Object.keys(hello).sort(), ["function.js", "manifest.json"]);
  assert.equal(Buffer.from(hello["function.js"] ?? "", "base64").toString("utf8"), readFileSync(`${fixturesDir}/hello/function.js`, "utf8"));
});

test("a result saved whole can be the object argument of a later step", async (t) => {
  const policy = { allowed_hosts: ["api.example.com"], default_deny: true, configured: true };
  const server = await serve(t, (_req, res) => sendJson(res, 200, policy));
  const report = await runScenario(
    scenario({
      steps: [
        { call: "egress.get", save: { policy: "." } },
        { call: "egress.put", args: { body: "${policy}" }, expect: { result: { default_deny: true } } },
      ],
    }),
    contextOf(server),
  );
  assert.ok(report.passed, report.problems.join("; "));
  assert.deepEqual(server.requests[1]?.json(), policy);
});

test("functions.deploy deploys a fixture and returns what the publish answered", async (t) => {
  const server = await serve(t, (req, res) => {
    const route = `${req.method} ${req.path}`;
    if (route === `GET ${fns}/conf-abc12345-hello`) {
      sendError(res, 404, "CS_NOT_FOUND", "function not found");
    } else if (route === `POST ${fns}`) {
      sendJson(res, 201, functionRecord("conf-abc12345-hello"));
    } else if (route.endsWith("/draft")) {
      sendJson(res, 200, { draft_id: "drf_1", sha256: "s", size_bytes: 1, expires_at_ms: 1 });
    } else if (route.endsWith("/versions")) {
      sendJson(res, 201, { version: 1, sha256: "s", published_at_ms: 2 });
    } else {
      sendError(res, 404, "CS_NOT_FOUND", `no route ${route}`);
    }
  });
  const report = await runScenario(
    scenario({
      steps: [
        {
          call: "functions.deploy",
          args: { fixture: "hello", function: "conf-${run}-hello", alias: "live", config: { authz: { invoke_http_roles: ["r"] } } },
          expect: { result: { version: 1, sha256: "s" } },
        },
      ],
    }),
    contextOf(server),
  );
  assert.ok(report.passed, report.problems.join("; "));
  // The publish names the alias: no request follows it.
  assert.equal(server.requests.length, 4);
  const published = server.requests[3]?.json() as { alias: unknown; config: { authz: { invoke_http_roles: unknown } } };
  assert.equal(published.alias, "live");
  assert.deepEqual(published.config.authz.invoke_http_roles, ["r"]);
});

test("functions.deploy without a function leaves the name to the SDK: the manifest's, before the directory's", async (t) => {
  const server = await serve(t, everyFunction());
  const report = await runScenario(
    scenario({ steps: [{ call: "functions.deploy", args: { fixture: "named" }, expect: { result: { version: 4 } } }] }),
    contextOf(server),
  );
  assert.ok(report.passed, report.problems.join("; "));
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    [`GET ${fns}/named-by-manifest`, `PUT ${fns}/named-by-manifest/draft`, `POST ${fns}/named-by-manifest/versions`],
  );
});

test("the log methods give strings, the JSON page and entries", async (t) => {
  const server = await serve(t, (req, res) => {
    if (req.query.get("format") === "ndjson") {
      res.writeHead(200, { "content-type": "application/x-ndjson" });
      res.end('{"offset":0,"line":"line 1"}\n{"offset":1,"line":"line 2"}\n{"eof":true,"next_cursor":"2","truncated":false}\n');
      return;
    }
    sendJson(res, 200, { chunks: ["line 1"], cursor: "1", next_cursor: "1", truncated: false });
  });
  const report = await runScenario(
    scenario({
      steps: [
        { call: "logs.list", args: { activation_id: "a1", query: { limit: 2 } }, expect: { result: ["line 1", "line 2"] } },
        { call: "logs.listPage", args: { activation_id: "a1", query: { limit: 1 } }, expect: { result: { chunks: ["line 1"], cursor: "1", next_cursor: "1", truncated: false } } },
        { call: "logs.follow", args: { activation_id: "a1" }, expect: { result: [{ offset: 0, line: "line 1" }, { offset: 1, line: "line 2" }] } },
      ],
    }),
    contextOf(server),
  );
  assert.ok(report.passed, report.problems.join("; "));
});

test("invocations.http gives status, headers and body, and the gateway's own envelope as an API error", async (t) => {
  const gateway = await serve(t, (req, res) => {
    if (req.path.endsWith("/missing/live")) {
      sendError(res, 404, "CS_NOT_FOUND", "function not found");
      return;
    }
    res.setHeader("x-many", ["a", "b"]);
    res.writeHead(404, { "content-type": "text/plain", "X-Echo": req.headers["x-trace"] ?? "" });
    res.end(`no user ${req.url} ${req.body.toString("utf8")}`);
  });
  const control = await serve(t, (_req, res) => sendJson(res, 500, {}));
  const report = await runScenario(
    scenario({
      steps: [
        {
          call: "invocations.http",
          args: { function: "web", ref: "live", method: "POST", subpath: "users/7", query: { q: 1 }, headers: { "x-trace": "t1" }, body: "héllo" },
          expect: {
            result: {
              status: 404,
              headers: { "content-type": "text/plain", "x-echo": "t1", "x-many": "a, b" },
              body: "no user /v1/web/acme/default/web/live/users/7?q=1 héllo",
            },
          },
        },
        { call: "invocations.http", args: { function: "missing", ref: "live", method: "GET" }, expect: { error: { status: 404, code: "CS_NOT_FOUND" } } },
      ],
    }),
    contextOf(control, gateway),
  );
  assert.ok(report.passed, report.problems.join("; "));
  assert.equal(control.requests.length, 0);
});

test("a step whose method or arguments the suite does not have fails before any request", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, {}));
  const ctx = contextOf(server);
  const unknownMethod = await runScenario(scenario({ steps: [{ call: "functions.rename" }] }), ctx);
  assert.match(unknownMethod.problems[0] ?? "", /no method functions\.rename/);
  const unknownArg = await runScenario(scenario({ steps: [{ call: "functions.get", args: { function: "x", fn: "y" } }] }), ctx);
  assert.match(unknownArg.problems[0] ?? "", /fn is not an argument of functions\.get/);
  const missingArg = await runScenario(scenario({ steps: [{ call: "functions.get" }] }), ctx);
  assert.match(missingArg.problems[0] ?? "", /needs the argument function/);
  const unknownQuery = await runScenario(scenario({ steps: [{ call: "functions.list", args: { query: { cursor: "c" } } }] }), ctx);
  assert.match(unknownQuery.problems[0] ?? "", /cursor is not a query parameter of functions\.list/);
  assert.equal(server.requests.length, 0);
});
