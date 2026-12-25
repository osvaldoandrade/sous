import assert from "node:assert/strict";
import { createHash, generateKeyPairSync, sign, verify, type KeyObject } from "node:crypto";
import { test } from "node:test";
import { SousApiError, SousError, signatureHeader, signingPayload, type SignRequest, type VersionConfig } from "../src/index.js";
import { ed25519Signer } from "../src/node/index.js";
import {
  clientOf,
  controlPlane,
  drafted,
  draftFiles,
  everyFunction,
  fns,
  functionRecord,
  sendError,
  sendJson,
  serve,
  storedConfig,
  type Handler,
} from "./helpers.js";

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

test("deploy creates a missing function, uploads the draft, and publishes with the manifest's limits and the alias", async (t) => {
  const server = await serve(t, controlPlane(false));
  const manifest = JSON.stringify({ name: "hello", runtime: "cs-js", limits: { timeoutMs: 3000, memoryMb: 64, maxConcurrency: 0 } });
  const result = await clientOf(server).functions.deploy(
    { files: { "manifest.json": manifest, "function.js": "export default () => 'hi'" } },
    { alias: "prod", config: { authz: { invoke_http_roles: ["role:app"] } } },
  );
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    [`GET ${fns}/hello`, `POST ${fns}`, `PUT ${fns}/hello/draft`, `POST ${fns}/hello/versions`],
  );
  assert.deepEqual(server.requests[1]?.json(), { name: "hello", runtime: "cs-js", entry: "function.js", handler: "default" });
  assert.deepEqual(draftFiles(server.requests[2]), { "manifest.json": manifest, "function.js": "export default () => 'hi'" });
  assert.deepEqual(server.requests[3]?.json(), {
    draft_id: "drf_1",
    config: storedConfig({ authz: { invoke_http_roles: ["role:app"] }, timeout_ms: 3000, memory_mb: 64 }),
    alias: "prod",
  });
  assert.equal(result.created, true);
  assert.equal(result.function.name, "hello");
  assert.deepEqual(result.version, { version: 4, sha256: "9f", published_at_ms: 2 });
  assert.equal(result.alias?.alias, "prod");
});

test("deploy names the alias in the publish, which moves it with the version, as Go does: no request follows the publish", async (t) => {
  const server = await serve(t, controlPlane(true));
  const result = await clientOf(server).functions.deploy({ files: { "manifest.json": '{"name":"hello"}', "function.js": "x" } }, { alias: "prod" });
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    [`GET ${fns}/hello`, `PUT ${fns}/hello/draft`, `POST ${fns}/hello/versions`],
  );
  assert.deepEqual(server.requests[2]?.json(), { draft_id: "drf_1", config: storedConfig(), alias: "prod" });
  assert.deepEqual(result.alias, { alias: "prod", version: 4, updated_at_ms: 2 });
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
  // A manifest without limits or capabilities gives the defaults, every field explicit.
  assert.deepEqual(server.requests[2]?.json(), { draft_id: "drf_1", config: storedConfig() });
  assert.equal(result.created, false);
  assert.equal(result.alias, undefined);
});

test("deploy takes a function for missing on the code CS_NOT_FOUND, not on the status 404 alone", async (t) => {
  // The 404 of a server that has no such route, such as another one behind
  // the base URL, and a 404 with another code.
  const answers: Handler[] = [
    (_req, res) => {
      res.writeHead(404, { "content-type": "text/plain" });
      res.end("404 page not found");
    },
    (_req, res) => sendError(res, 404, "CS_IMPORT_NOT_FOUND", "no such import"),
  ];
  for (const answer of answers) {
    const plane = controlPlane(false);
    const server = await serve(t, (req, res) => (req.method === "GET" ? answer(req, res) : plane(req, res)));
    const outcome = await clientOf(server)
      .functions.deploy({ files: { "manifest.json": '{"name":"hello"}', "function.js": "x" } })
      .then(
        (result) => `deployed, created: ${result.created}`,
        (e: unknown) => e,
      );
    assert.deepEqual(
      server.requests.map((r) => `${r.method} ${r.path}`),
      [`GET ${fns}/hello`],
    );
    assert.ok(outcome instanceof SousApiError && outcome.status === 404 && outcome.code !== "CS_NOT_FOUND", String(outcome));
  }
});

test("deploy retries its create and its publish, each under a key of its own", async (t) => {
  const plane = controlPlane(false);
  const failed = new Set<string>();
  const server = await serve(t, (req, res) => {
    if (req.method !== "POST" || failed.has(req.path)) {
      return plane(req, res);
    }
    // The first create is refused, and the first publish gets no answer.
    failed.add(req.path);
    if (req.path === fns) {
      sendError(res, 503, "CS_STORAGE_UNAVAILABLE", "CefasDB is out of reach");
    } else {
      res.socket?.destroy();
    }
  });
  const sous = clientOf(server);
  const source = { files: { "manifest.json": '{"name":"hello"}', "function.js": "x" } };
  await sous.functions.deploy(source);
  await sous.functions.deploy(source);
  const posts = server.requests.filter((r) => r.method === "POST");
  assert.deepEqual(
    posts.map((r) => r.path),
    [fns, fns, `${fns}/hello/versions`, `${fns}/hello/versions`, fns, `${fns}/hello/versions`],
  );
  const keys = posts.map((r) => String(r.headers["idempotency-key"]));
  for (const key of keys) {
    assert.match(key, /^[0-9a-f]{32}$/);
  }
  assert.equal(keys[0], keys[1]);
  assert.equal(keys[2], keys[3]);
  assert.equal(new Set(keys).size, 4);
});

test("a limit given to deploy wins over the manifest's", async (t) => {
  const server = await serve(t, controlPlane(true));
  await clientOf(server).functions.deploy(
    { files: { "manifest.json": '{"name":"hello","limits":{"timeoutMs":3000}}', "function.js": "x" } },
    { config: { timeout_ms: 500 } },
  );
  assert.deepEqual(server.requests[2]?.json(), { draft_id: "drf_1", config: storedConfig({ timeout_ms: 500 }) });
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

test("deploy refuses a member of the manifest of another type than its own, before it sends anything, as Go and Rust do", async (t) => {
  const server = await serve(t, controlPlane(true));
  const sous = clientOf(server);
  const cases: Array<[Record<string, unknown>, string]> = [
    [{ runtime: 5 }, "the runtime of manifest.json is not a string"],
    [{ durability: true }, "the durability of manifest.json is not a string"],
    [{ logs: ["live"] }, "the logs of manifest.json is not a string"],
    [{ limits: "big" }, "the limits of manifest.json is not an object"],
    [{ limits: { timeoutMs: "3000" } }, "the limits.timeoutMs of manifest.json is not a whole number"],
    [{ limits: { memoryMb: 1.5 } }, "the limits.memoryMb of manifest.json is not a whole number"],
    [{ limits: { maxConcurrency: true } }, "the limits.maxConcurrency of manifest.json is not a whole number"],
    [{ capabilities: [] }, "the capabilities of manifest.json is not an object"],
    [{ capabilities: { kv: "ctr:" } }, "the capabilities.kv of manifest.json is not an object"],
    [{ capabilities: { kv: { prefixes: "ctr:" } } }, "the capabilities.kv.prefixes of manifest.json is not a list of strings"],
    [{ capabilities: { kv: { ops: ["get", 1] } } }, "the capabilities.kv.ops of manifest.json is not a list of strings"],
    [{ capabilities: { codeq: { publishTopics: {} } } }, "the capabilities.codeq.publishTopics of manifest.json is not a list of strings"],
    [{ capabilities: { http: { allowHosts: ["api.example.com"], timeoutMs: "1500" } } }, "the capabilities.http.timeoutMs of manifest.json is not a whole number"],
    [{ capabilities: { invoke: { functions: "notify" } } }, "the capabilities.invoke.functions of manifest.json is not a list of strings"],
    [{ capabilities: { cadence: ["orders"] } }, "the capabilities.cadence of manifest.json is not an object"],
    [{ capabilities: { cadence: { domains: "orders" } } }, "the capabilities.cadence.domains of manifest.json is not a list of strings"],
    [{ capabilities: { cadence: { domains: ["orders", null] } } }, "the capabilities.cadence.domains of manifest.json is not a list of strings"],
    [{ imports: ["zod"] }, "the imports of manifest.json is not an object"],
    [{ imports: { zod: "lib/zod.js" } }, 'the imports["zod"] of manifest.json is not an object'],
    [{ imports: { zod: { path: 5 } } }, 'the imports["zod"].path of manifest.json is not a string'],
    [{ sampling: "tail" }, "the sampling of manifest.json is not an object"],
    [{ sampling: { mode: 1 } }, "the sampling.mode of manifest.json is not a string"],
    [{ sampling: { headPerMinute: "10" } }, "the sampling.headPerMinute of manifest.json is not a whole number"],
    [{ sampling: { tailOnError: "yes" } }, "the sampling.tailOnError of manifest.json is not true or false"],
    [{ sampling: { tailOnSlowMs: 2.5 } }, "the sampling.tailOnSlowMs of manifest.json is not a whole number"],
    [{ sampling: { probability: "0.5" } }, "the sampling.probability of manifest.json is not a number"],
  ];
  for (const [members, message] of cases) {
    const manifest = JSON.stringify({ name: "hello", ...members });
    await assert.rejects(
      sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x", "lib/zod.js": "z" } }),
      (e: unknown) => e instanceof SousError && e.message === message,
      manifest,
    );
  }
  assert.equal(server.requests.length, 0);
  // A member that is null is as absent, as in Go.
  const nulls = { runtime: null, durability: null, logs: null, limits: { timeoutMs: null }, capabilities: { kv: null, http: { allowHosts: null } }, imports: { zod: null }, sampling: null };
  await sous.functions.deploy({ files: { "manifest.json": JSON.stringify({ name: "hello", ...nulls }), "function.js": "x" } });
  assert.deepEqual(server.requests[2]?.json(), { draft_id: "drf_1", config: storedConfig() });
});

test("functions.deploy, which has no directory, names the function as its options do or else its manifest, and fails without a name", async (t) => {
  const server = await serve(t, everyFunction());
  const sous = clientOf(server);
  const deployed = async (manifest: unknown, name?: string): Promise<string> => {
    const result = await sous.functions.deploy({ files: { "manifest.json": JSON.stringify(manifest), "function.js": "x" } }, { name });
    return result.function.name;
  };
  assert.equal(await deployed({ name: "from-manifest" }, "from-options"), "from-options");
  assert.equal(await deployed({ name: "from-manifest" }), "from-manifest");
  assert.equal(await deployed({ name: "from-manifest" }, ""), "from-manifest", "an empty name in the options is none");
  const before = server.requests.length;
  for (const manifest of [{}, { name: "" }, { name: "  " }, { name: null }]) {
    await assert.rejects(deployed(manifest), (e: unknown) => e instanceof TypeError && /needs the name of the function/.test(e.message));
  }
  await assert.rejects(deployed({ name: 5 }), (e: unknown) => e instanceof SousError && /name of manifest\.json is not a string/.test(e.message));
  assert.equal(server.requests.length, before);
});

test("deploy refuses a function that runs on another runtime than its manifest names, and uploads nothing", async (t) => {
  const server = await serve(t, everyFunction("cs-python"));
  const sous = clientOf(server);
  const source = (manifest: unknown) => ({ files: { "manifest.json": JSON.stringify(manifest), "function.js": "x", "function.py": "x" } });
  for (const manifest of [{ name: "hello" }, { name: "hello", runtime: "cs-js" }]) {
    await assert.rejects(
      sous.functions.deploy(source(manifest)),
      (e: unknown) => e instanceof SousError && e.message === "function hello runs on cs-python, and its manifest names cs-js",
    );
  }
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    [`GET ${fns}/hello`, `GET ${fns}/hello`],
  );
  // The runtime of the function is deployed.
  await sous.functions.deploy(source({ name: "hello", runtime: "cs-python" }));
  assert.equal(server.requests.at(-1)?.path, `${fns}/hello/versions`);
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

test("deploy publishes the durability and the logs of the manifest as written, for the server to judge, as Go and Rust do", async (t) => {
  const server = await serve(t, controlPlane(true));
  const sous = clientOf(server);
  const published = (n: number): Record<string, unknown> => (server.requests[n]?.json() as { config: Record<string, unknown> }).config;
  await sous.functions.deploy({ files: { "manifest.json": JSON.stringify({ name: "hello", durability: "fast", logs: "verbose" }), "function.js": "x" } });
  assert.equal(published(2)["durability"], "fast");
  assert.equal(published(2)["logs"], "verbose");
  // An empty one is none.
  await sous.functions.deploy({ files: { "manifest.json": JSON.stringify({ name: "hello", durability: "", logs: "" }), "function.js": "x" } });
  assert.equal("durability" in published(5), false);
  assert.equal("logs" in published(5), false);
});

test("a limit at 0 is the manifest's, or 0", async (t) => {
  const server = await serve(t, controlPlane(true));
  await clientOf(server).functions.deploy(
    { files: { "manifest.json": '{"name":"hello","limits":{"timeoutMs":3000}}', "function.js": "x" } },
    { config: { timeout_ms: 0, memory_mb: 0 } },
  );
  assert.deepEqual(server.requests[2]?.json(), { draft_id: "drf_1", config: storedConfig({ timeout_ms: 3000 }) });
});

test("deploy uploads the files that imports name by path, and needs them", async (t) => {
  const server = await serve(t, controlPlane(true));
  const manifest = JSON.stringify({ name: "hello", imports: { zod: { path: "lib/zod.js" }, remote: { url: "https://mirror/x.js" } } });
  const sous = clientOf(server);
  await assert.rejects(sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x" } }), /lib\/zod\.js/);
  assert.equal(server.requests.length, 0);
  await sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x", "lib/zod.js": "z" } });
  assert.deepEqual(Object.keys(draftFiles(server.requests[1])).sort(), ["function.js", "lib/zod.js", "manifest.json"]);
  // An import must name a file as the control plane takes it: by a clean relative path.
  const before = server.requests.length;
  for (const path of ["./lib/zod.js", "../shared/x.js", "/etc/hosts", "lib//zod.js"]) {
    const unclean = JSON.stringify({ name: "hello", imports: { up: { path } } });
    const message = `the import "up" names ${JSON.stringify(path)}, which is not a clean relative path inside the function directory: the server refuses such a file name`;
    await assert.rejects(
      sous.functions.deploy({ files: { "manifest.json": unclean, "function.js": "x", [path]: "z" } }),
      (e: unknown) => e instanceof SousError && e.message === message,
      path,
    );
  }
  assert.equal(server.requests.length, before);
});

test("deploy publishes the manifest's capabilities, in the control plane's shape, unless the config gives its own", async (t) => {
  const server = await serve(t, controlPlane(true));
  const sous = clientOf(server);
  const manifest = JSON.stringify({
    name: "hello",
    capabilities: { kv: { prefixes: ["ctr:"], ops: ["get"] }, codeq: { publishTopics: ["jobs.*"] }, http: { allowHosts: ["api.example.com"] } },
  });
  await sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x" } });
  assert.deepEqual((server.requests[2]?.json() as { config: { capabilities: unknown } }).config.capabilities, {
    kv: { prefixes: ["ctr:"], ops: ["get"] },
    codeq: { publish_topics: ["jobs.*"] },
    http: { allow_hosts: ["api.example.com"], timeout_ms: 0 },
  });
  const own = { kv: { prefixes: ["mine:"], ops: ["set"] } };
  await sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x" } }, { config: { capabilities: own } });
  assert.deepEqual((server.requests[5]?.json() as { config: { capabilities: unknown } }).config.capabilities, own);
});

test("deploy publishes the Cadence domains the manifest may use, and leaves cadence out when it lists none", async (t) => {
  const server = await serve(t, controlPlane(true));
  const sous = clientOf(server);
  const manifest = (cadence: unknown): string => JSON.stringify({ name: "hello", capabilities: { kv: { prefixes: ["ctr:"], ops: ["get"] }, cadence } });
  const published = (n: number): Record<string, unknown> =>
    (server.requests[n]?.json() as { config: { capabilities: Record<string, unknown> } }).config.capabilities;
  await sous.functions.deploy({ files: { "manifest.json": manifest({ domains: ["orders", "billing"] }), "function.js": "x" } });
  assert.deepEqual(published(2)["cadence"], { domains: ["orders", "billing"] });
  await sous.functions.deploy({ files: { "manifest.json": manifest({ domains: [] }), "function.js": "x" } });
  assert.equal("cadence" in published(5), false);
  await sous.functions.deploy({ files: { "manifest.json": manifest(null), "function.js": "x" } });
  assert.equal("cadence" in published(8), false);
  await sous.functions.deploy({ files: { "manifest.json": manifest({ domains: null }), "function.js": "x" } });
  assert.equal("cadence" in published(11), false);
});

test("deploy publishes the functions the manifest may call, and leaves invoke out when it lists none", async (t) => {
  const server = await serve(t, controlPlane(true));
  const sous = clientOf(server);
  const manifest = (invoke: unknown): string => JSON.stringify({ name: "hello", capabilities: { kv: { prefixes: ["ctr:"], ops: ["get"] }, invoke } });
  const published = (n: number): Record<string, unknown> =>
    (server.requests[n]?.json() as { config: { capabilities: Record<string, unknown> } }).config.capabilities;
  await sous.functions.deploy({ files: { "manifest.json": manifest({ functions: ["notify", "billing/charge"] }), "function.js": "x" } });
  assert.deepEqual(published(2)["invoke"], { functions: ["notify", "billing/charge"] });
  await sous.functions.deploy({ files: { "manifest.json": manifest({ functions: [] }), "function.js": "x" } });
  assert.equal("invoke" in published(5), false);
  await sous.functions.deploy({ files: { "manifest.json": manifest(undefined), "function.js": "x" } });
  assert.equal("invoke" in published(8), false);
});

// What the control plane does with a signed publish, written apart from the
// SDK: the configuration of the request with the manifest's defaults
// (internal/app/publish), its canonical form, the payload of the wiki, and
// the Ed25519 signature checked with the tenant's public key.
function signingControlPlane(publicKey: KeyObject): Handler {
  let manifest: Record<string, any> = {};
  let draftSha = "";
  return (req, res) => {
    const route = `${req.method} ${req.path}`;
    if (route === `GET ${fns}/hello`) {
      sendJson(res, 200, { function: functionRecord("hello"), aliases: [], latest_version: null });
    } else if (route === `PUT ${fns}/hello/draft`) {
      const files = (req.json() as { files: Record<string, string> }).files;
      manifest = JSON.parse(Buffer.from(files["manifest.json"] ?? "", "base64").toString("utf8")) as Record<string, any>;
      draftSha = createHash("sha256").update(req.body).digest("hex");
      sendJson(res, 200, { ...drafted, sha256: draftSha });
    } else if (route === `POST ${fns}/hello/versions`) {
      const config: Record<string, any> = { ...(req.json() as { config?: Record<string, unknown> }).config };
      const limits = manifest["limits"] ?? {};
      const caps = manifest["capabilities"] ?? {};
      config["timeout_ms"] ||= limits.timeoutMs ?? 0;
      config["memory_mb"] ||= limits.memoryMb ?? 0;
      config["max_concurrency"] ||= limits.maxConcurrency ?? 0;
      config["durability"] ||= manifest["durability"];
      const sampling = manifest["sampling"] as Record<string, unknown> | undefined;
      config["sampling"] ??=
        sampling === undefined
          ? undefined
          : {
              mode: sampling["mode"],
              head_per_minute: sampling["headPerMinute"],
              tail_on_error: sampling["tailOnError"],
              tail_on_slow_ms: sampling["tailOnSlowMs"],
              probability: sampling["probability"],
            };
      config["logs"] ||= manifest["logs"];
      config["capabilities"] ??= {
        kv: { prefixes: caps.kv?.prefixes ?? null, ops: caps.kv?.ops ?? null },
        codeq: { publish_topics: caps.codeq?.publishTopics ?? null },
        http: { allow_hosts: caps.http?.allowHosts ?? null, timeout_ms: caps.http?.timeoutMs ?? 0 },
      };
      const authz = config["authz"] ?? {};
      const normalized = {
        authz: {
          invoke_cadence_roles: authz.invoke_cadence_roles ?? [],
          invoke_http_roles: authz.invoke_http_roles ?? [],
          invoke_schedule_roles: authz.invoke_schedule_roles ?? [],
        },
        capabilities: config["capabilities"] ?? {},
        // The canonical form names the durability only when it is async.
        ...(config["durability"] === "async" ? { durability: "async" } : {}),
        // And the sampling, with every member, when there is a policy.
        ...(config["sampling"] === undefined ? {} : { sampling: canonicalSampling(config["sampling"] as Record<string, unknown>) }),
        env: config["env"] ?? {},
        // and the logs only when they are live.
        ...(config["logs"] === "live" ? { logs: "live" } : {}),
        max_concurrency: config["max_concurrency"],
        memory_mb: config["memory_mb"],
        secrets: config["secrets"] ?? [],
        timeout_ms: config["timeout_ms"],
      };
      const sorted = (v: unknown): unknown =>
        Array.isArray(v) ? v.map(sorted) : v !== null && typeof v === "object" ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sorted((v as Record<string, unknown>)[k])])) : v;
      const digest = createHash("sha256").update(JSON.stringify(sorted(normalized))).digest();
      const [kid = "", signature = ""] = String(req.headers["x-cs-signature"] ?? "").split(":");
      const field = (bytes: Buffer): Buffer => {
        const length = Buffer.alloc(4);
        length.writeUInt32BE(bytes.length);
        return Buffer.concat([length, bytes]);
      };
      const payload = Buffer.concat([
        Buffer.from("cs.bundle.signature.v2\0"),
        ...[Buffer.from(kid), Buffer.from(draftSha, "hex"), Buffer.from("acme"), Buffer.from("default"), Buffer.from("hello"), digest].map(field),
      ]);
      if (!verify(null, payload, publicKey, Buffer.from(signature, "base64"))) {
        sendError(res, 400, "CS_SIGNATURE_INVALID", "the signature does not verify");
        return;
      }
      sendJson(res, 201, { version: 7, sha256: draftSha, published_at_ms: 1 });
    } else {
      sendError(res, 404, "CS_NOT_FOUND", `no route ${route}`);
    }
  };
}

test("a signed deploy verifies at a control plane that fills in the manifest's defaults", async (t) => {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const seed = privateKey.export({ format: "der", type: "pkcs8" }).subarray(-32);
  const server = await serve(t, signingControlPlane(publicKey));
  const sous = clientOf(server);
  const manifest = JSON.stringify({
    name: "hello",
    limits: { timeoutMs: 3000, memoryMb: 64 },
    capabilities: { kv: { prefixes: ["ctr:"], ops: ["get", "set"] }, http: { allowHosts: ["api.example.com"], timeoutMs: 1500 } },
  });
  const files = { "manifest.json": manifest, "function.js": "export default () => 'olá';" };
  const config = { authz: { invoke_http_roles: ["role:app"] }, env: { GREETING: "olá <world>" } };
  const result = await sous.functions.deploy({ files }, { config, sign: ed25519Signer("kid_0123456789ab", seed) });
  assert.equal(result.version.version, 7);
  const bare = await sous.functions.deploy({ files: { "manifest.json": '{"name":"hello"}', "function.js": "x" } }, { sign: ed25519Signer("kid_0123456789ab", seed) });
  assert.equal(bare.version.version, 7);

  // Signing the configuration as given, without the manifest's defaults, is what failed.
  const unfilled = async (request: SignRequest): Promise<string> => {
    const payload = await signingPayload("kid_0123456789ab", {
      bundleSha256: request.draft.sha256,
      tenant: request.tenant,
      namespace: request.namespace,
      function: request.function,
      config,
    });
    return signatureHeader("kid_0123456789ab", new Uint8Array(sign(null, payload, privateKey)));
  };
  await assert.rejects(sous.functions.deploy({ files }, { config, sign: unfilled }), { status: 400, code: "CS_SIGNATURE_INVALID" });
});

test("a signed deploy covers the durability, from the options or else from the manifest", async (t) => {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const seed = privateKey.export({ format: "der", type: "pkcs8" }).subarray(-32);
  const server = await serve(t, signingControlPlane(publicKey));
  const sous = clientOf(server);
  const sign = ed25519Signer("kid_0123456789ab", seed);
  const cases: Array<[string, VersionConfig["durability"], unknown]> = [
    ['{"name":"hello","durability":"async"}', undefined, "async"],
    ['{"name":"hello"}', "async", "async"],
    ['{"name":"hello","durability":"async"}', "sync", "sync"],
    ['{"name":"hello"}', undefined, undefined],
  ];
  for (const [manifest, durability, published] of cases) {
    const config: VersionConfig = durability === undefined ? {} : { durability };
    const result = await sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x" } }, { config, sign });
    assert.equal(result.version.version, 7);
    const sent = server.requests.at(-1)?.json() as { config: { durability?: unknown } };
    assert.equal(sent.config.durability, published, manifest);
  }
});

function canonicalSampling(policy: Record<string, unknown>): Record<string, unknown> {
  return {
    head_per_minute: policy["head_per_minute"] ?? 0,
    mode: policy["mode"] ?? "",
    probability: policy["probability"] ?? 0,
    tail_on_error: policy["tail_on_error"] ?? false,
    tail_on_slow_ms: policy["tail_on_slow_ms"] ?? 0,
  };
}

test("a signed deploy covers the sampling, from the options or else from the manifest", async (t) => {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const seed = privateKey.export({ format: "der", type: "pkcs8" }).subarray(-32);
  const server = await serve(t, signingControlPlane(publicKey));
  const sous = clientOf(server);
  const sign = ed25519Signer("kid_0123456789ab", seed);
  const head = { mode: "head", head_per_minute: 10 };
  const cases: Array<[string, VersionConfig["sampling"], unknown]> = [
    ['{"name":"hello","sampling":{"mode":"tail","tailOnError":true,"tailOnSlowMs":250}}', undefined, { mode: "tail", tail_on_error: true, tail_on_slow_ms: 250 }],
    ['{"name":"hello"}', head, head],
    ['{"name":"hello","sampling":{"mode":"tail","tailOnError":true}}', head, head],
    ['{"name":"hello"}', undefined, undefined],
  ];
  for (const [manifest, sampling, published] of cases) {
    const config: VersionConfig = sampling === undefined ? {} : { sampling };
    const result = await sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x" } }, { config, sign });
    assert.equal(result.version.version, 7);
    const sent = server.requests.at(-1)?.json() as { config: { sampling?: unknown } };
    assert.deepEqual(sent.config.sampling, published, manifest);
  }
});

test("a signed deploy covers the logs, from the options or else from the manifest", async (t) => {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const seed = privateKey.export({ format: "der", type: "pkcs8" }).subarray(-32);
  const server = await serve(t, signingControlPlane(publicKey));
  const sous = clientOf(server);
  const sign = ed25519Signer("kid_0123456789ab", seed);
  const cases: Array<[string, VersionConfig["logs"], unknown]> = [
    ['{"name":"hello","logs":"live"}', undefined, "live"],
    ['{"name":"hello"}', "live", "live"],
    ['{"name":"hello","logs":"live"}', "end", "end"],
    ['{"name":"hello"}', undefined, undefined],
  ];
  for (const [manifest, logs, published] of cases) {
    const config: VersionConfig = logs === undefined ? {} : { logs };
    const result = await sous.functions.deploy({ files: { "manifest.json": manifest, "function.js": "x" } }, { config, sign });
    assert.equal(result.version.version, 7);
    const sent = server.requests.at(-1)?.json() as { config: { logs?: unknown } };
    assert.equal(sent.config.logs, published, manifest);
  }
});

test("deploy refuses to sign a function whose manifest declares imports, before it sends anything", async (t) => {
  const server = await serve(t, controlPlane(true));
  const sous = clientOf(server);
  const manifest = JSON.stringify({ name: "hello", imports: { zod: { url: "https://mirror.example/zod.js" } } });
  const files = { "manifest.json": manifest, "function.js": "x" };
  await assert.rejects(sous.functions.deploy({ files }, { sign: () => "kid_1:c2ln" }), (e: unknown) => e instanceof SousError && /declares imports/.test(e.message));
  assert.equal(server.requests.length, 0);
  // Unsigned, the same function deploys: the control plane freezes its imports.
  await sous.functions.deploy({ files });
  assert.equal(server.requests.length, 3);
});
