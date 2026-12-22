import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { SousError } from "../src/index.js";
import { deploy, readApiKeyFile, readFunctionDirectory } from "../src/node/index.js";
import { clientOf, controlPlane, draftFiles, fns, serve } from "./helpers.js";

// A directory of the test t with the files, removed when it ends.
async function directory(t: TestContext, files: Record<string, string>): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "sous-sdk-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  for (const [name, content] of Object.entries(files)) {
    await writeFile(join(dir, name), content);
  }
  return dir;
}

const manifest = JSON.stringify({
  name: "hello",
  schema: "cs.function.script.v1",
  runtime: "cs-js",
  entry: "function.js",
  handler: "default",
  limits: { timeoutMs: 3000, memoryMb: 64, maxConcurrency: 1 },
});

test("deploy reads the function's directory and does what cs fn publish does", async (t) => {
  const dir = await directory(t, {
    "manifest.json": manifest,
    "function.js": "export default async () => ({ statusCode: 200, body: 'hi' })",
    "README.md": "not part of the bundle",
  });
  const server = await serve(t, controlPlane(false));
  const result = await deploy(clientOf(server), dir, { alias: "prod" });
  assert.equal(result.created, true);
  assert.equal(result.version.version, 4);
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    [`GET ${fns}/hello`, `POST ${fns}`, `PUT ${fns}/hello/draft`, `POST ${fns}/hello/versions`, `PUT ${fns}/hello/aliases/prod`],
  );
  assert.deepEqual(Object.keys(draftFiles(server.requests[2])).sort(), ["function.js", "manifest.json"]);
  assert.deepEqual(server.requests[3]?.json(), {
    draft_id: "drf_1",
    config: { timeout_ms: 3000, memory_mb: 64, max_concurrency: 1 },
  });
});

test("a Python function is read from function.py and created with it", async (t) => {
  const dir = await directory(t, {
    "manifest.json": JSON.stringify({ name: "hello", runtime: "cs-python" }),
    "function.py": "def handler(event, ctx):\n    return {}\n",
  });
  const source = await readFunctionDirectory(dir);
  assert.deepEqual(Object.keys(source.files).sort(), ["function.py", "manifest.json"]);
  const server = await serve(t, controlPlane(false, "cs-python"));
  await deploy(clientOf(server), dir);
  assert.deepEqual(server.requests[1]?.json(), { name: "hello", runtime: "cs-python", entry: "function.py", handler: "default" });
});

test("a directory without manifest.json or without the entry file is an error that names it", async (t) => {
  const empty = await directory(t, {});
  await assert.rejects(readFunctionDirectory(empty), (e: unknown) => e instanceof SousError && /no manifest\.json in/.test(e.message));
  const noCode = await directory(t, { "manifest.json": '{"runtime":"cs-wasm"}' });
  await assert.rejects(readFunctionDirectory(noCode), (e: unknown) => e instanceof SousError && /no module\.wasm in/.test(e.message));
  const broken = await directory(t, { "manifest.json": "{not json" });
  await assert.rejects(readFunctionDirectory(broken), (e: unknown) => e instanceof SousError && e.message.includes("manifest.json"));
});

test("readApiKeyFile reads the key without the white space around it", async (t) => {
  const dir = await directory(t, { key: "  tikti-key-1\n", blank: "\n" });
  assert.equal(await readApiKeyFile(join(dir, "key")), "tikti-key-1");
  await assert.rejects(readApiKeyFile(join(dir, "blank")), SousError);
  await assert.rejects(readApiKeyFile(join(dir, "missing")), { code: "ENOENT" });
});
