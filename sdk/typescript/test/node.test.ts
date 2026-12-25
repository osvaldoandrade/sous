import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import { test, type TestContext } from "node:test";
import { SousError } from "../src/index.js";
import { deploy, readApiKeyFile, readFunctionDirectory } from "../src/node/index.js";
import { clientOf, controlPlane, draftFiles, everyFunction, fns, serve, storedConfig } from "./helpers.js";

// A directory of the test t with the files, removed when it ends.
async function directory(t: TestContext, files: Record<string, string>): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "sous-sdk-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  for (const [name, content] of Object.entries(files)) {
    await mkdir(dirname(join(dir, name)), { recursive: true });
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
    config: storedConfig({ timeout_ms: 3000, memory_mb: 64, max_concurrency: 1 }),
  });
});

test("deploy names the function as its options do, or else its manifest, or else its directory", async (t) => {
  const server = await serve(t, everyFunction());
  const sous = clientOf(server);
  // The function a deploy of a directory named from-directory, with this manifest, publishes.
  const deployed = async (manifest: unknown, name?: string, inside = ""): Promise<string> => {
    const parent = await directory(t, {
      "from-directory/manifest.json": JSON.stringify(manifest),
      "from-directory/function.js": "x",
      "from-directory/lib/notes.txt": "x",
    });
    // Not joined, which would take the ".." of inside away.
    const result = await deploy(sous, `${join(parent, "from-directory")}${inside}`, { name });
    return result.function.name;
  };
  assert.equal(await deployed({ name: "from-manifest" }, "from-options"), "from-options");
  assert.equal(await deployed({ name: "from-manifest" }), "from-manifest");
  assert.equal(await deployed({}), "from-directory");
  assert.equal(await deployed({ name: "from-manifest" }, ""), "from-manifest", "an empty name in the options is none");
  assert.equal(await deployed({ name: "  " }), "from-directory", "a blank name in the manifest is none");
  assert.equal(await deployed({ name: null }), "from-directory");
  assert.equal(await deployed({}, undefined, "/lib/.."), "from-directory", "the base name is that of the absolute path");
  const before = server.requests.length;
  await assert.rejects(deployed({ name: 5 }), (e: unknown) => e instanceof SousError && /name of manifest\.json is not a string/.test(e.message));
  assert.equal(server.requests.length, before);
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

test("a member of manifest.json of another type than its own is an error that names it", async (t) => {
  const dir = await directory(t, { "manifest.json": JSON.stringify({ name: "hello", runtime: 5 }), "function.js": "x" });
  await assert.rejects(
    readFunctionDirectory(dir),
    (e: unknown) => e instanceof SousError && e.message === `${join(dir, "manifest.json")}: the runtime of manifest.json is not a string`,
  );
  const server = await serve(t, controlPlane(false));
  const limits = await directory(t, { "manifest.json": JSON.stringify({ name: "hello", limits: { timeoutMs: "3000" } }), "function.js": "x" });
  await assert.rejects(deploy(clientOf(server), limits), (e: unknown) => e instanceof SousError && e.message.endsWith("the limits.timeoutMs of manifest.json is not a whole number"));
  assert.equal(server.requests.length, 0);
});

test("readApiKeyFile reads the key without the white space around it", async (t) => {
  const dir = await directory(t, { key: "  tikti-key-1\n", blank: "\n" });
  assert.equal(await readApiKeyFile(join(dir, "key")), "tikti-key-1");
  await assert.rejects(readApiKeyFile(join(dir, "blank")), SousError);
  await assert.rejects(readApiKeyFile(join(dir, "missing")), { code: "ENOENT" });
});

test("the files that imports name by path are read, and none may be outside the directory", async (t) => {
  const imports = { zod: { path: "lib/zod.js" }, remote: { url: "https://mirror.example/x.js" } };
  const dir = await directory(t, {
    "manifest.json": JSON.stringify({ name: "hello", imports }),
    "function.js": "import z from 'zod';",
    "lib/zod.js": "export default 1;",
  });
  const source = await readFunctionDirectory(dir);
  assert.deepEqual(Object.keys(source.files).sort(), ["function.js", "lib/zod.js", "manifest.json"]);

  const missing = await directory(t, { "manifest.json": JSON.stringify({ imports }), "function.js": "x" });
  await assert.rejects(readFunctionDirectory(missing), /no lib\/zod\.js in/);

  // An import must name a file as the control plane takes it: by a clean relative path.
  for (const path of ["./lib/zod.js", "lib/../lib/zod.js", "../x.js", "/etc/hosts", "lib//zod.js", "lib/./zod.js", "lib\\zod.js", "lib/"]) {
    const unclean = await directory(t, {
      "manifest.json": JSON.stringify({ imports: { up: { path } } }),
      "function.js": "x",
      "lib/zod.js": "export default 1;",
    });
    const message = `the import "up" names ${JSON.stringify(path)}, which is not a clean relative path inside the function directory: the server refuses such a file name`;
    await assert.rejects(readFunctionDirectory(unclean), (e: unknown) => e instanceof SousError && e.message.endsWith(message), path);
  }

  const outside = await directory(t, { "secret.js": "s" });
  const linked = await directory(t, { "manifest.json": JSON.stringify({ imports: { s: { path: "lib/secret.js" } } }), "function.js": "x" });
  await mkdir(join(linked, "lib"), { recursive: true });
  await symlink(relative(join(linked, "lib"), join(outside, "secret.js")), join(linked, "lib", "secret.js"));
  await assert.rejects(readFunctionDirectory(linked), /is outside/);
});

// Makes a symbolic link at link to target, by a path relative to the directory of link.
async function relativeLink(target: string, link: string): Promise<void> {
  await symlink(relative(dirname(link), target), link);
}

test("no file of the function is read through a symbolic link that leads out of the directory", async (t) => {
  const outside = await directory(t, { "secret.js": "a file of this machine", "manifest.json": "{}", "lib/secret.js": "a file of this machine" });
  const refused = (file: string) => (e: unknown) => e instanceof SousError && e.message.includes(`${file} is outside`);

  const entry = await directory(t, { "manifest.json": "{}" });
  await relativeLink(join(outside, "secret.js"), join(entry, "function.js"));
  await assert.rejects(readFunctionDirectory(entry), refused("function.js"));

  const manifestLink = await directory(t, { "function.js": "x" });
  await relativeLink(join(outside, "manifest.json"), join(manifestLink, "manifest.json"));
  await assert.rejects(readFunctionDirectory(manifestLink), refused("manifest.json"));

  const onTheWay = await directory(t, { "manifest.json": JSON.stringify({ imports: { s: { path: "lib/secret.js" } } }), "function.js": "x" });
  await relativeLink(join(outside, "lib"), join(onTheWay, "lib"));
  await assert.rejects(readFunctionDirectory(onTheWay), refused("lib/secret.js"));

  // A link that stays inside is followed, and so is a directory that is itself a link.
  const inside = await directory(t, { "manifest.json": "{}", "src/function.js": "inside", "..notes.js": "a name that starts with two dots" });
  await symlink(join("src", "function.js"), join(inside, "function.js"));
  const viaLink = join(outside, "current");
  await symlink(inside, viaLink);
  for (const dir of [inside, viaLink]) {
    const source = await readFunctionDirectory(dir);
    assert.equal(Buffer.from(source.files["function.js"] as Uint8Array).toString(), "inside");
  }
  // So is a chain of links with relative targets, through a directory that is a link.
  const chain = await directory(t, { "manifest.json": JSON.stringify({ imports: { z: { path: "vendor/zod.js" } } }), "src/lib/zod.js": "z", "src/main.js": "main" });
  await symlink(join("src", "lib"), join(chain, "vendor"));
  await symlink("main.js", join(chain, "src", "entry.js"));
  await symlink(join("src", "entry.js"), join(chain, "function.js"));
  const source = await readFunctionDirectory(chain);
  assert.deepEqual(
    Object.fromEntries(Object.entries(source.files).map(([name, bytes]) => [name, Buffer.from(bytes as Uint8Array).toString()])),
    { "manifest.json": JSON.stringify({ imports: { z: { path: "vendor/zod.js" } } }), "function.js": "main", "vendor/zod.js": "z" },
  );
});

test("a symbolic link whose target is an absolute path is refused wherever it leads, as Go refuses it", async (t) => {
  const refused = (file: string, link: string) => (e: unknown) =>
    e instanceof SousError && e.message.startsWith(`${file} is read through the symbolic link ${link}, whose target is an absolute path`);

  // To a file inside the directory.
  const entry = await directory(t, { "manifest.json": "{}", "src/function.js": "inside" });
  await symlink(join(entry, "src", "function.js"), join(entry, "function.js"));
  await assert.rejects(readFunctionDirectory(entry), refused("function.js", "function.js"));

  // A directory on the way, and a link that a link with a relative target leads to.
  const imports = JSON.stringify({ imports: { z: { path: "vendor/zod.js" } } });
  const onTheWay = await directory(t, { "manifest.json": imports, "function.js": "x", "lib/zod.js": "z" });
  await symlink(join(onTheWay, "lib"), join(onTheWay, "vendor"));
  await assert.rejects(readFunctionDirectory(onTheWay), refused("vendor/zod.js", "vendor"));
  const chained = await directory(t, { "manifest.json": "{}", "src/main.js": "inside" });
  await symlink(join(chained, "src", "main.js"), join(chained, "src", "entry.js"));
  await symlink(join("src", "entry.js"), join(chained, "function.js"));
  await assert.rejects(readFunctionDirectory(chained), refused("function.js", join("src", "entry.js")));

  // A deploy sends nothing.
  const server = await serve(t, controlPlane(false));
  const manifestLink = await directory(t, { "real.json": '{"name":"hello"}', "function.js": "x" });
  await symlink(join(manifestLink, "real.json"), join(manifestLink, "manifest.json"));
  await assert.rejects(deploy(clientOf(server), manifestLink), refused("manifest.json", "manifest.json"));
  assert.equal(server.requests.length, 0);
});
