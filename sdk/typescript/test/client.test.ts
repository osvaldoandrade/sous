import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { NoTenantError, SousClient, VERSION, type RequestOptions } from "../src/index.js";
import { clientOf, collect, functionRecord, sendError, sendJson, serve } from "./helpers.js";

const whoami = { sub: "svc", tenant: "acme", roles: [], expires_at: 0 };

// The body of a request that the fake fetch below does not read.
const body = {} as never;

// Every method of the client, as service.method, called with the options
// given, which carry the requestId.
const everyMethod: Readonly<Record<string, (sous: SousClient, options: RequestOptions) => Promise<unknown>>> = {
  "health.live": (s, o) => s.health.live(o),
  "health.ready": (s, o) => s.health.ready(o),
  "info.get": (s, o) => s.info.get(o),
  "auth.provider": (s, o) => s.auth.provider(o),
  "auth.whoami": (s, o) => s.auth.whoami(o),
  "namespaces.list": (s, o) => collect(s.namespaces.list(o)),
  "namespaces.listPage": (s, o) => s.namespaces.listPage(o),
  "functions.create": (s, o) => s.functions.create({ name: "hello" }, o),
  "functions.list": (s, o) => collect(s.functions.list(o)),
  "functions.listPage": (s, o) => s.functions.listPage(o),
  "functions.get": (s, o) => s.functions.get("hello", o),
  "functions.delete": (s, o) => s.functions.delete("hello", o),
  "functions.uploadDraft": (s, o) => s.functions.uploadDraft("hello", { files: { "manifest.json": "{}" } }, o),
  "functions.deploy": (s, o) => s.functions.deploy({ files: { "manifest.json": '{"name":"hello"}', "function.js": "x" } }, { ...o, alias: "prod" }),
  "versions.publish": (s, o) => s.versions.publish("hello", { draft_id: "drf_1" }, o),
  "versions.list": (s, o) => collect(s.versions.list("hello", o)),
  "versions.listPage": (s, o) => s.versions.listPage("hello", o),
  "versions.get": (s, o) => s.versions.get("hello", 1, o),
  "versions.sbom": (s, o) => s.versions.sbom("hello", 1, o),
  "aliases.set": (s, o) => s.aliases.set("hello", "prod", 1, o),
  "aliases.get": (s, o) => s.aliases.get("hello", "prod", o),
  "aliases.list": (s, o) => collect(s.aliases.list("hello", o)),
  "aliases.listPage": (s, o) => s.aliases.listPage("hello", o),
  "aliases.delete": (s, o) => s.aliases.delete("hello", "prod", o),
  "invocations.sync": (s, o) => s.invocations.sync("hello", { ref: { alias: "prod" } }, o),
  "invocations.async": (s, o) => s.invocations.async("hello", { ref: { alias: "prod" } }, o),
  "invocations.wait": (s, o) => s.invocations.wait("a1", o),
  "invocations.http": (s, o) => s.invocations.http("hello", "prod", o),
  "activations.list": (s, o) => collect(s.activations.list(o)),
  "activations.listPage": (s, o) => s.activations.listPage(o),
  "activations.get": (s, o) => s.activations.get("a1", o),
  "activations.tree": (s, o) => s.activations.tree("a1", o),
  "logs.list": (s, o) => collect(s.logs.list("a1", o)),
  "logs.listPage": (s, o) => s.logs.listPage("a1", o),
  "logs.follow": (s, o) => collect(s.logs.follow("a1", o)),
  "schedules.create": (s, o) => s.schedules.create(body, o),
  "schedules.list": (s, o) => collect(s.schedules.list(o)),
  "schedules.listPage": (s, o) => s.schedules.listPage(o),
  "schedules.get": (s, o) => s.schedules.get("nightly", o),
  "schedules.update": (s, o) => s.schedules.update("nightly", body, o),
  "schedules.delete": (s, o) => s.schedules.delete("nightly", o),
  "workers.create": (s, o) => s.workers.create(body, o),
  "workers.list": (s, o) => collect(s.workers.list(o)),
  "workers.listPage": (s, o) => s.workers.listPage(o),
  "workers.get": (s, o) => s.workers.get("w", o),
  "workers.update": (s, o) => s.workers.update("w", body, o),
  "workers.delete": (s, o) => s.workers.delete("w", o),
  "subscriptions.create": (s, o) => s.subscriptions.create(body, o),
  "subscriptions.list": (s, o) => collect(s.subscriptions.list(o)),
  "subscriptions.listPage": (s, o) => s.subscriptions.listPage(o),
  "subscriptions.get": (s, o) => s.subscriptions.get("s", o),
  "subscriptions.update": (s, o) => s.subscriptions.update("s", body, o),
  "subscriptions.delete": (s, o) => s.subscriptions.delete("s", o),
  "subscriptions.enable": (s, o) => s.subscriptions.enable("s", o),
  "subscriptions.disable": (s, o) => s.subscriptions.disable("s", o),
  "egress.get": (s, o) => s.egress.get(o),
  "egress.put": (s, o) => s.egress.put(body, o),
  "audit.list": (s, o) => collect(s.audit.list(o)),
  "audit.listPage": (s, o) => s.audit.listPage(o),
  "signingKeys.rotate": (s, o) => s.signingKeys.rotate(o),
  "signingKeys.active": (s, o) => s.signingKeys.active(o),
  "signingKeys.revoke": (s, o) => s.signingKeys.revoke("kid_1", o),
};

// The methods of the services of a client, as service.method.
function methodsOf(sous: SousClient): string[] {
  const names: string[] = [];
  for (const [service, value] of Object.entries(sous)) {
    if (typeof value === "object" && value !== null) {
      for (const method of Object.getOwnPropertyNames(Object.getPrototypeOf(value))) {
        if (method !== "constructor") {
          names.push(`${service}.${method}`);
        }
      }
    }
  }
  return names.sort();
}

test("every method sends the requestId of its options with each of its requests", async () => {
  // One answer that every call can read: a page, a function, a final
  // activation, a draft and a version, or a log of one line.
  const answer = { items: [], next_cursor: "", function: functionRecord("hello"), aliases: [], latest_version: null, status: "success", draft_id: "drf_1", version: 1 };
  const sent: { call: string; requestId: string | null }[] = [];
  let current = "";
  const fetcher: typeof fetch = (_input, init) => {
    const headers = new Headers(init?.headers);
    sent.push({ call: current, requestId: headers.get("x-request-id") });
    return Promise.resolve(
      headers.get("accept") === "application/x-ndjson"
        ? new Response('{"offset":0,"line":"a"}\n{"eof":true,"next_cursor":"1","truncated":false}\n', { status: 200 })
        : new Response(JSON.stringify(answer), { status: 200, headers: { "content-type": "application/json" } }),
    );
  };
  const sous = new SousClient({ baseUrl: "http://sous.test", tenant: "acme", fetch: fetcher });
  assert.deepEqual(Object.keys(everyMethod).sort(), methodsOf(sous), "the methods this test calls");
  for (const [name, call] of Object.entries(everyMethod)) {
    current = name;
    await call(sous, { requestId: `req-${name}` });
    const requests = sent.filter((s) => s.call === name);
    assert.ok(requests.length > 0, `${name} sent nothing`);
    assert.deepEqual(
      requests.map((r) => r.requestId),
      requests.map(() => `req-${name}`),
      name,
    );
  }
});

test("each attempt of a call carries the same requestId", async (t) => {
  let answered = 0;
  const server = await serve(t, (_req, res) => (answered++ === 0 ? sendError(res, 503, "CS_STORAGE_UNAVAILABLE", "out of reach") : sendJson(res, 200, whoami)));
  await clientOf(server).auth.whoami({ requestId: "req-42" });
  assert.deepEqual(
    server.requests.map((r) => r.headers["x-request-id"]),
    ["req-42", "req-42"],
  );
});

test("a requestId that a header cannot hold is refused before anything is sent, and an empty one is none", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { ...whoami, items: [], next_cursor: "" }));
  const sous = clientOf(server);
  for (const requestId of ["req\n42", "req\r\nx-other: 1", "réq-42", "req\u0000"]) {
    await assert.rejects(sous.auth.whoami({ requestId }), TypeError, JSON.stringify(requestId));
    await assert.rejects(collect(sous.functions.list({ requestId })), TypeError, JSON.stringify(requestId));
  }
  assert.equal(server.requests.length, 0);
  for (const requestId of ["", " ", "req 42"]) {
    await sous.auth.whoami({ requestId });
  }
  assert.deepEqual(
    server.requests.map((r) => r.headers["x-request-id"]),
    [undefined, undefined, "req 42"],
  );
});

test("VERSION is the version of package.json", () => {
  const pkg = JSON.parse(readFileSync(fileURLToPath(new URL("../../package.json", import.meta.url)), "utf8")) as { version: string };
  assert.equal(VERSION, pkg.version);
});

test("the User-Agent names the SDK, after the product of the caller", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, whoami));
  await clientOf(server).auth.whoami();
  await clientOf(server, { userAgent: "deployer/2.1" }).auth.whoami();
  assert.deepEqual(
    server.requests.map((r) => r.headers["user-agent"]),
    [`sous-ts/${VERSION}`, `deployer/2.1 sous-ts/${VERSION}`],
  );
});

test("withNamespace and withTenant return copies that differ in that field only", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { items: [], next_cursor: "" }));
  const sous = clientOf(server, { namespace: "payments" });
  const other = sous.withNamespace("billing");
  const elsewhere = other.withTenant("globex");
  assert.equal(sous.namespace, "payments");
  assert.equal(other.namespace, "billing");
  assert.equal(other.tenant, "acme");
  assert.equal(elsewhere.tenant, "globex");
  assert.equal(elsewhere.namespace, "billing");
  await sous.schedules.listPage();
  await other.schedules.listPage();
  await elsewhere.schedules.listPage();
  assert.deepEqual(
    server.requests.map((r) => r.path),
    [
      "/v1/tenants/acme/namespaces/payments/schedules",
      "/v1/tenants/acme/namespaces/billing/schedules",
      "/v1/tenants/globex/namespaces/billing/schedules",
    ],
  );
});

test("the copies share the fetch of the client", async () => {
  const seen: string[] = [];
  const fetcher: typeof fetch = (input) => {
    seen.push(String(input));
    return Promise.resolve(new Response(JSON.stringify({ items: [], next_cursor: "" }), { status: 200 }));
  };
  const sous = new SousClient({ baseUrl: "http://sous.test/api/", tenant: "acme", fetch: fetcher });
  await sous.withNamespace("other").functions.listPage();
  assert.deepEqual(seen, ["http://sous.test/api/v1/tenants/acme/namespaces/other/functions"]);
});

test("the namespace is default unless given", () => {
  assert.equal(new SousClient({ baseUrl: "http://localhost:8080", tenant: "acme" }).namespace, "default");
});

test("a client needs an http base URL", () => {
  assert.throws(() => new SousClient({ baseUrl: "localhost:8080", tenant: "acme" }), TypeError);
  assert.throws(() => new SousClient({ baseUrl: "http://h/?x=1", tenant: "acme" }), TypeError);
  assert.throws(() => new SousClient({ baseUrl: "http://h", tenant: "acme", namespace: "" }), TypeError);
  assert.throws(() => new SousClient({ baseUrl: "http://h", gatewayUrl: "nope", tenant: "acme" }), TypeError);
});

test("withTenant with an empty tenant gives a copy without one, as in the Go and Rust SDKs", async (t) => {
  const server = await serve(t, (req, res) => (req.path === "/healthz" ? sendJson(res, 200, { status: "ok" }) : sendJson(res, 200, whoami)));
  const sous = clientOf(server, { namespace: "billing" });
  const none = sous.withTenant("");
  assert.equal(none.tenant, "");
  assert.equal(none.namespace, "billing");
  await assert.rejects(none.functions.listPage(), NoTenantError);
  await assert.rejects(none.invocations.http("hello", "prod"), NoTenantError);
  await none.health.live();
  await none.auth.whoami();
  assert.deepEqual(
    server.requests.map((r) => r.path),
    ["/healthz", "/v1/auth/whoami"],
  );
  assert.equal(none.withTenant("acme").tenant, "acme");
});

test("a client without a tenant refuses, unsent, the calls that name one until withTenant", async (t) => {
  const server = await serve(t, (req, res) =>
    req.path === "/v1/auth/whoami"
      ? sendJson(res, 200, whoami)
      : req.path === "/healthz"
        ? sendJson(res, 200, { status: "ok" })
        : sendJson(res, 200, { items: [], next_cursor: "" }),
  );
  const login = clientOf(server, { tenant: undefined });
  assert.equal(login.tenant, "");
  await login.health.live();
  const who = await login.auth.whoami();
  await assert.rejects(login.functions.listPage(), NoTenantError);
  await assert.rejects(login.functions.get("hello"), NoTenantError);
  await assert.rejects(collect(login.functions.list()), NoTenantError);
  await assert.rejects(login.invocations.http("hello", "prod"), NoTenantError);
  assert.deepEqual(
    server.requests.map((r) => r.path),
    ["/healthz", "/v1/auth/whoami"],
  );
  await login.withTenant(who.tenant).functions.listPage();
  assert.equal(server.requests[2]?.path, "/v1/tenants/acme/namespaces/default/functions");
});
