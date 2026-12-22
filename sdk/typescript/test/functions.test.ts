import assert from "node:assert/strict";
import { test } from "node:test";
import { SousError, type SignRequest } from "../src/index.js";
import { clientOf, controlPlane, drafted, draftFiles, fns, functionRecord, sendJson, serve } from "./helpers.js";

test("uploadDraft sends the files as JSON, each in base64", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, drafted));
  const binary = new Uint8Array(70_000).map((_, i) => i % 256);
  const answer = await clientOf(server).functions.uploadDraft("hello", {
    files: { "manifest.json": '{"runtime":"cs-js","name":"ünï"}', "module.wasm": binary },
  });
  assert.deepEqual(answer, drafted);
  const sent = server.requests[0];
  assert.equal(sent?.method, "PUT");
  assert.equal(sent?.path, `${fns}/hello/draft`);
  assert.equal(sent?.headers["content-type"], "application/json");
  const files = (sent?.json() as { files: Record<string, string> }).files;
  assert.equal(Buffer.from(files["manifest.json"] ?? "", "base64").toString("utf8"), '{"runtime":"cs-js","name":"ünï"}');
  assert.deepEqual(new Uint8Array(Buffer.from(files["module.wasm"] ?? "", "base64")), binary);
});

test("uploadDraft sends an archive as it is: gzip by default, or tar", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, drafted));
  const sous = clientOf(server);
  const archive = new Uint8Array([0x1f, 0x8b, 8, 0, 1, 2]);
  await sous.functions.uploadDraft("hello", { archive });
  await sous.functions.uploadDraft("hello", { archive: archive.buffer, format: "tar" });
  assert.deepEqual(
    server.requests.map((r) => r.headers["content-type"]),
    ["application/gzip", "application/x-tar"],
  );
  assert.deepEqual([...(server.requests[0]?.body ?? [])], [...archive]);
});

test("sbom returns the document as text, or as the bytes stored", async (t) => {
  const document = '{"bomFormat":"CycloneDX","specVersion":"1.5"}';
  const server = await serve(t, (_req, res) => {
    res.writeHead(200, { "content-type": "application/vnd.cyclonedx+json; version=1.5" });
    res.end(document);
  });
  const sous = clientOf(server);
  assert.equal(await sous.versions.sbom("hello", 4), document);
  const bytes = await sous.versions.sbom("hello", 4, { as: "bytes" });
  assert.ok(bytes instanceof Uint8Array);
  assert.equal(new TextDecoder().decode(bytes), document);
  assert.equal(server.requests[0]?.path, `${fns}/hello/versions/4/sbom`);
});

test("publish sends the signature header when one is given", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 201, { version: 1, sha256: "s", published_at_ms: 1 }));
  await clientOf(server).versions.publish("hello", { draft_id: "drf_1" }, { signature: "kid_1:c2ln" });
  assert.equal(server.requests[0]?.headers["x-cs-signature"], "kid_1:c2ln");
});

test("get asks for a deleted function only when told to", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { function: functionRecord("hello"), aliases: [], latest_version: null }));
  const sous = clientOf(server);
  await sous.functions.get("hello");
  await sous.functions.get("hello", { includeDeleted: true });
  assert.deepEqual(
    server.requests.map((r) => r.query.toString()),
    ["", "include_deleted=true"],
  );
});

test("deploy creates a missing function, uploads the draft, publishes with the manifest's limits and sets the alias", async (t) => {
  const server = await serve(t, controlPlane(false));
  const manifest = JSON.stringify({ name: "hello", runtime: "cs-js", limits: { timeoutMs: 3000, memoryMb: 64, maxConcurrency: 0 } });
  const result = await clientOf(server).functions.deploy(
    { files: { "manifest.json": manifest, "function.js": "export default () => 'hi'" } },
    { alias: "prod", config: { authz: { invoke_http_roles: ["role:app"] } } },
  );
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    [`GET ${fns}/hello`, `POST ${fns}`, `PUT ${fns}/hello/draft`, `POST ${fns}/hello/versions`, `PUT ${fns}/hello/aliases/prod`],
  );
  assert.deepEqual(server.requests[1]?.json(), { name: "hello", runtime: "cs-js", entry: "function.js", handler: "default" });
  assert.deepEqual(draftFiles(server.requests[2]), { "manifest.json": manifest, "function.js": "export default () => 'hi'" });
  assert.deepEqual(server.requests[3]?.json(), {
    draft_id: "drf_1",
    config: { authz: { invoke_http_roles: ["role:app"] }, timeout_ms: 3000, memory_mb: 64 },
  });
  assert.deepEqual(server.requests[4]?.json(), { version: 4 });
  assert.equal(result.created, true);
  assert.equal(result.function.name, "hello");
  assert.deepEqual(result.version, { version: 4, sha256: "9f", published_at_ms: 2 });
  assert.equal(result.alias?.alias, "prod");
});

test("deploy of a function that exists creates nothing, and moves no alias without one", async (t) => {
  const server = await serve(t, controlPlane(true));
  const result = await clientOf(server).functions.deploy(
    { files: { "manifest.json": '{"runtime":"cs-js"}', "function.js": "x" } },
    { name: "hello" },
  );
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    [`GET ${fns}/hello`, `PUT ${fns}/hello/draft`, `POST ${fns}/hello/versions`],
  );
  // A manifest without limits leaves the configuration to the control plane.
  assert.deepEqual(server.requests[2]?.json(), { draft_id: "drf_1" });
  assert.equal(result.created, false);
  assert.equal(result.alias, undefined);
});

test("a limit given to deploy wins over the manifest's", async (t) => {
  const server = await serve(t, controlPlane(true));
  await clientOf(server).functions.deploy(
    { files: { "manifest.json": '{"name":"hello","limits":{"timeoutMs":3000}}', "function.js": "x" } },
    { config: { timeout_ms: 500 } },
  );
  assert.deepEqual(server.requests[2]?.json(), { draft_id: "drf_1", config: { timeout_ms: 500 } });
});

test("deploy needs a manifest, a name and a runtime it knows", async (t) => {
  const server = await serve(t, controlPlane(true));
  const sous = clientOf(server);
  await assert.rejects(sous.functions.deploy({ files: { "function.js": "x" } }), SousError);
  await assert.rejects(sous.functions.deploy({ files: { "manifest.json": "{}", "function.js": "x" } }), TypeError);
  await assert.rejects(sous.functions.deploy({ files: { "manifest.json": "[1]" } }, { name: "hello" }), SousError);
  await assert.rejects(sous.functions.deploy({ files: { "manifest.json": '{"runtime":"cs-cobol"}' } }, { name: "hello" }), /unknown runtime/);
  assert.equal(server.requests.length, 0);
});

test("deploy signs the version with what the signature covers, and the configuration it publishes", async (t) => {
  const server = await serve(t, controlPlane(true));
  const seen: SignRequest[] = [];
  await clientOf(server).functions.deploy(
    { files: { "manifest.json": '{"name":"hello","limits":{"memoryMb":64}}', "function.js": "x" } },
    {
      sign: (request) => {
        seen.push(request);
        return `kid_1:${request.draft.draft_id}`;
      },
    },
  );
  assert.equal(seen.length, 1);
  assert.deepEqual({ ...seen[0], config: undefined }, { tenant: "acme", namespace: "default", function: "hello", draft: drafted, config: undefined });
  assert.deepEqual(seen[0]?.config, (server.requests[2]?.json() as { config: unknown }).config);
  assert.equal(server.requests[2]?.headers["x-cs-signature"], "kid_1:drf_1");
});

test("a limit at 0 is the manifest's, or left out", async (t) => {
  const server = await serve(t, controlPlane(true));
  await clientOf(server).functions.deploy(
    { files: { "manifest.json": '{"name":"hello","limits":{"timeoutMs":3000}}', "function.js": "x" } },
    { config: { timeout_ms: 0, memory_mb: 0 } },
  );
  assert.deepEqual(server.requests[2]?.json(), { draft_id: "drf_1", config: { timeout_ms: 3000 } });
});

test("deploy uploads the files that imports name by path, and needs them", async (t) => {
  const server = await serve(t, controlPlane(true));
  const manifest = JSON.stringify({ name: "hello", imports: { zod: { path: "lib/zod.js" }, remote: { url: "https://mirror/x.js" } } });
  const sous = clientOf(server);
  await assert.rejects(sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x" } }), /lib\/zod\.js/);
  assert.equal(server.requests.length, 0);
  await sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x", "lib/zod.js": "z" } });
  assert.deepEqual(Object.keys(draftFiles(server.requests[1])).sort(), ["function.js", "lib/zod.js", "manifest.json"]);
  const outside = JSON.stringify({ name: "hello", imports: { up: { path: "../shared/x.js" } } });
  await assert.rejects(sous.functions.deploy({ files: { "manifest.json": outside, "function.js": "x" } }), /not a clean path/);
});
