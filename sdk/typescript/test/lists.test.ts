import assert from "node:assert/strict";
import { test } from "node:test";
import { clientOf, collect, functionRecord, sendJson, serve } from "./helpers.js";

// Three pages of functions, the second one empty, as a list that filters may answer.
const pages: Record<string, { items: unknown[]; next_cursor: string }> = {
  "": { items: [functionRecord("aaa"), functionRecord("bbb")], next_cursor: "c1" },
  c1: { items: [], next_cursor: "c2" },
  c2: { items: [functionRecord("ccc")], next_cursor: "" },
};

test("list walks every page, following the cursors until one is empty", async (t) => {
  const server = await serve(t, (req, res) => sendJson(res, 200, pages[req.query.get("cursor") ?? ""]));
  const names = (await collect(clientOf(server).functions.list({ limit: 2 }))).map((f) => f.name);
  assert.deepEqual(names, ["aaa", "bbb", "ccc"]);
  assert.deepEqual(
    server.requests.map((r) => r.query.toString()),
    ["limit=2", "limit=2&cursor=c1", "limit=2&cursor=c2"],
  );
});

test("a cursor that does not move ends the list: a server that repeats itself is not read for ever", async (t) => {
  // Every page names the same next cursor.
  const server = await serve(t, (_req, res) => sendJson(res, 200, { items: [functionRecord("aaa")], next_cursor: "c1" }));
  let items = 0;
  for await (const item of clientOf(server).functions.list()) {
    assert.equal(item.name, "aaa");
    if (++items > 5) {
      break;
    }
  }
  assert.equal(items, 2, "the first page, and the one that names its own cursor");
  assert.deepEqual(
    server.requests.map((r) => r.query.toString()),
    ["", "cursor=c1"],
  );
});

test("a loop that stops early asks for no more pages", async (t) => {
  const server = await serve(t, (req, res) => sendJson(res, 200, pages[req.query.get("cursor") ?? ""]));
  for await (const item of clientOf(server).functions.list()) {
    assert.equal(item.name, "aaa");
    break;
  }
  assert.equal(server.requests.length, 1);
});

test("listPage reads one page from the cursor given", async (t) => {
  const server = await serve(t, (req, res) => sendJson(res, 200, pages[req.query.get("cursor") ?? ""]));
  const page = await clientOf(server).functions.listPage({ cursor: "c2", limit: 10 });
  assert.deepEqual(page, pages["c2"]);
  assert.equal(server.requests[0]?.url, "/v1/tenants/acme/namespaces/default/functions?limit=10&cursor=c2");
});

test("the lists of every service page the same way", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { items: [], next_cursor: "" }));
  const sous = clientOf(server);
  await collect(sous.namespaces.list());
  await collect(sous.versions.list("hello"));
  await collect(sous.aliases.list("hello"));
  await collect(sous.schedules.list());
  await collect(sous.workers.list());
  await collect(sous.subscriptions.list());
  await collect(sous.withNamespace("other").functions.list());
  assert.deepEqual(
    server.requests.map((r) => r.path),
    [
      "/v1/tenants/acme/namespaces",
      "/v1/tenants/acme/namespaces/default/functions/hello/versions",
      "/v1/tenants/acme/namespaces/default/functions/hello/aliases",
      "/v1/tenants/acme/namespaces/default/schedules",
      "/v1/tenants/acme/namespaces/default/cadence/workers",
      "/v1/tenants/acme/namespaces/default/subscriptions",
      "/v1/tenants/acme/namespaces/other/functions",
    ],
  );
});

test("the activations and the audit history are listed with their filters", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { items: [], next_cursor: "" }));
  const sous = clientOf(server);
  await sous.activations.listPage({ namespace: "payments", function: "reconcile", status: "error", since: 10, until: 20, limit: 5 });
  await collect(sous.audit.list({ since: 7, actor: "svc", action: "function.delete" }));
  assert.equal(
    server.requests[0]?.url,
    "/v1/tenants/acme/activations?namespace=payments&function=reconcile&status=error&since=10&until=20&limit=5",
  );
  assert.equal(server.requests[1]?.url, "/v1/tenants/acme/audit?since=7&actor=svc&action=function.delete");
});
