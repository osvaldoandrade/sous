import assert from "node:assert/strict";
import { test } from "node:test";
import { clientOf, drafted, fns, functionRecord, sendJson, serve } from "./helpers.js";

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
