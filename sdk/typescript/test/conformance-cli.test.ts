import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { runConformance } from "../conformance/cli.js";
import { sendJson, serve, type TestServer } from "./helpers.js";

const suite = {
  format: "sous-conformance/v1",
  scenarios: [
    { name: "alive", description: "the server is alive", steps: [{ call: "health.live", expect: { result: { status: "ok" } } }] },
    { name: "who", description: "the key logs in", steps: [{ call: "auth.whoami", expect: { result: { tenant: "${env.tenant}", sub: "key-default" } } }] },
    { name: "who-admin", description: "the admin key logs in", steps: [{ call: "auth.whoami", as: "admin", expect: { result: { sub: "key-admin" } } }] },
    { name: "wrong", description: "an expectation the server does not meet", steps: [{ name: "speaks v2", call: "info.get", expect: { result: { api_version: "v2" } } }] },
  ],
};

// A control plane that names itself as Tikti, and logs in each API key as a subject of its name.
async function stack(t: TestContext): Promise<TestServer> {
  const server: TestServer = await serve(t, (req, res) => {
    switch (req.path) {
      case "/v1/auth/provider":
        sendJson(res, 200, { provider: "tikti", issuer: "i", token_url: `${server.url}/token`, audience: "sous" });
        return;
      case "/token": {
        const key = new URLSearchParams(req.body.toString("utf8")).get("client_secret");
        sendJson(res, 200, { access_token: `token-of-${key}`, expires_in: 300 });
        return;
      }
      case "/v1/auth/whoami": {
        const key = (req.headers.authorization ?? "").replace("Bearer token-of-", "");
        sendJson(res, 200, { sub: `key-${key}`, tenant: "acme", roles: [], expires_at: 0 });
        return;
      }
      case "/v1/info":
        sendJson(res, 200, { version: "v1.0.0", api_version: "v1" });
        return;
      default:
        sendJson(res, 200, { status: "ok" });
    }
  });
  return server;
}

async function suiteFile(t: TestContext): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "sous-suite-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, "scenarios.json");
  await writeFile(path, JSON.stringify(suite));
  return path;
}

function environment(server: TestServer): Record<string, string> {
  return {
    SOUS_CONFORMANCE_BASE_URL: server.url,
    SOUS_CONFORMANCE_GATEWAY_URL: server.url,
    SOUS_STACK_TENANT: "acme",
    SOUS_STACK_LOGIN_CREDENTIAL: "default",
    SOUS_STACK_READER_CREDENTIAL: "reader",
    SOUS_STACK_OTHER_TENANT: "globex",
    SOUS_STACK_THROTTLED_TENANT: "slow",
    SOUS_STACK_THROTTLED_CREDENTIAL: "throttled",
    SOUS_STACK_ADMIN_TENANT: "admin-dev",
    SOUS_STACK_ADMIN_CREDENTIAL: "admin",
  };
}

async function run(env: Record<string, string>, suitePath: string): Promise<{ code: number; lines: string[]; warnings: string[] }> {
  const lines: string[] = [];
  const warnings: string[] = [];
  const code = await runConformance({
    env,
    suitePath,
    fixturesDir: "/nowhere",
    write: (line) => lines.push(line),
    warn: (line) => warnings.push(line),
  });
  return { code, lines, warnings };
}

test("the runner writes PASS or FAIL for each scenario, and fails when one fails", async (t) => {
  const server = await stack(t);
  const { code, lines } = await run(environment(server), await suiteFile(t));
  assert.equal(code, 1);
  assert.equal(lines.length, 4);
  assert.equal(lines[0], "PASS alive");
  assert.equal(lines[1], "PASS who");
  assert.equal(lines[2], "PASS who-admin");
  assert.match(lines[3] ?? "", /^FAIL wrong: step 1 \(speaks v2, info\.get\): expected a result that matches \{"api_version":"v2"\}; got the result /);
  // The API key of the default principal was exchanged at the token URL the provider named.
  assert.ok(server.requests.some((r) => r.path === "/token"));
});

test("SOUS_CONFORMANCE_RUN picks the scenarios by name", async (t) => {
  const server = await stack(t);
  const { code, lines } = await run({ ...environment(server), SOUS_CONFORMANCE_RUN: "^(alive|who)$" }, await suiteFile(t));
  assert.equal(code, 0);
  assert.deepEqual(lines, ["PASS alive", "PASS who"]);
});

test("a run that cannot start fails: a variable missing, a filter that is wrong or matches nothing", async (t) => {
  const server = await stack(t);
  const path = await suiteFile(t);
  const env = environment(server);
  const { SOUS_STACK_READER_CREDENTIAL: _reader, SOUS_CONFORMANCE_GATEWAY_URL: _gateway, ...without } = env;
  const missing = await run(without, path);
  assert.equal(missing.code, 2);
  assert.match(missing.warnings[0] ?? "", /needs SOUS_CONFORMANCE_GATEWAY_URL, SOUS_STACK_READER_CREDENTIAL/);
  assert.equal((await run({ ...env, SOUS_CONFORMANCE_RUN: "(" }, path)).code, 2);
  assert.equal((await run({ ...env, SOUS_CONFORMANCE_RUN: "^nothing$" }, path)).code, 2);
  assert.equal((await run(env, `${path}.missing`)).code, 2);
  assert.equal(server.requests.length, 0);
});
