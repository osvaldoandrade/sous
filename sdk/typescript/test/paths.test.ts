import assert from "node:assert/strict";
import { test } from "node:test";
import { clientOf, functionRecord, sendJson, serve } from "./helpers.js";

// Names that a careless client would turn into other routes or queries.
const names = ["a/b", "a?b=c", "a#b", "../x", "a..b", "..x", "x/../../y", "%2F", "a b", "ünï"];

test("a name holding / ? # or .. reaches the server as one segment", async (t) => {
  const server = await serve(t, (_req, res) =>
    sendJson(res, 200, { function: functionRecord("x"), aliases: [], latest_version: null }),
  );
  const sous = clientOf(server);
  for (const name of names) {
    await sous.functions.get(name);
  }
  const prefix = "/v1/tenants/acme/namespaces/default/functions/";
  assert.equal(server.requests.length, names.length);
  server.requests.forEach((received, i) => {
    assert.ok(received.path.startsWith(prefix), received.url);
    const rest = received.path.slice(prefix.length);
    assert.ok(!rest.includes("/"), `${received.url} has more than one segment after the prefix`);
    assert.equal(decodeURIComponent(rest), names[i]);
    assert.equal(received.query.toString(), "");
  });
});

test("the tenant and the namespace are escaped as well", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { items: [], next_cursor: "" }));
  await clientOf(server, { tenant: "t/x", namespace: "n?y" }).functions.listPage();
  assert.equal(server.requests[0]?.path, "/v1/tenants/t%2Fx/namespaces/n%3Fy/functions");
});

test("every kind of name is one segment: aliases, versions, activations, keys, subscriptions, schedules", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, {}));
  const sous = clientOf(server);
  await sous.aliases.get("f/n", "a#1");
  await sous.versions.get("f/n", 3);
  await sous.activations.get("id/../x");
  await sous.signingKeys.revoke("k?1");
  await sous.subscriptions.enable("s/1");
  await sous.invocations.sync("f:x", { ref: { alias: "prod" } });
  await sous.schedules.update("s/2", { ref: { function: "f" } });
  assert.deepEqual(
    server.requests.map((r) => r.path),
    [
      "/v1/tenants/acme/namespaces/default/functions/f%2Fn/aliases/a%231",
      "/v1/tenants/acme/namespaces/default/functions/f%2Fn/versions/3",
      "/v1/tenants/acme/activations/id%2F..%2Fx",
      "/v1/tenants/acme/signing-keys/k%3F1:revoke",
      "/v1/tenants/acme/namespaces/default/subscriptions/s%2F1:enable",
      "/v1/tenants/acme/namespaces/default/functions/f%3Ax:invoke",
      "/v1/tenants/acme/namespaces/default/schedules/s%2F2",
    ],
  );
});

test("a name that a URL would resolve to another route is refused before any request", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 204, {}));
  const sous = clientOf(server);
  for (const name of ["..", ".", ""]) {
    await assert.rejects(sous.aliases.delete("hello", name), TypeError);
    await assert.rejects(sous.functions.delete(name), TypeError);
  }
  assert.equal(server.requests.length, 0);
});

test("the subpath of a gateway request keeps its slashes and escapes each segment", async (t) => {
  const server = await serve(t, (_req, res) => {
    res.writeHead(200);
    res.end("ok");
  });
  const sous = clientOf(server);
  await sous.invocations.http("hello", "prod", { path: "/users/a b/x?y#z", query: { q: "1 2" } });
  assert.equal(server.requests[0]?.url, "/v1/web/acme/default/hello/prod/users/a%20b/x%3Fy%23z?q=1+2");
});

test("a subpath that climbs out of the function is refused", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, {}));
  const sous = clientOf(server);
  await assert.rejects(sous.invocations.http("hello", "prod", { path: "../other/prod" }), TypeError);
  await assert.rejects(sous.invocations.http("hello", "prod", { path: "a/./b" }), TypeError);
  await assert.rejects(sous.invocations.http("hello", "..", {}), TypeError);
  assert.equal(server.requests.length, 0);
});
