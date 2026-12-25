import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { NoTenantError, SousClient, VERSION } from "../src/index.js";
import { clientOf, collect, sendJson, serve } from "./helpers.js";

const whoami = { sub: "svc", tenant: "acme", roles: [], expires_at: 0 };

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
