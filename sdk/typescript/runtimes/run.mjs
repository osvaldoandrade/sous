// Runs client.mjs with a JavaScript runtime against a local HTTP server that
// stands in for Sous:
//
//   node runtimes/run.mjs <node|deno|bun> [client.mjs]
//
// The client imports the SDK by its name: the one installed beside the file
// given, or, for the client of this directory on Node, the dist/ of this
// package. Nothing is installed or downloaded. A runtime that is not there is
// a failure.
import { spawn } from "node:child_process";
import { createServer } from "node:http";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = (path) => fileURLToPath(new URL(path, import.meta.url));
const [runtime, client = here("client.mjs")] = process.argv.slice(2);
const functionDir = here("../../conformance/fixtures/hello");

// The command line of each runtime. Deno may reach the server and read the
// function to deploy, and nothing else.
const commands = {
  node: () => ["node"],
  deno: (host) => [
    "deno", "run", "--no-prompt", "--no-lock", "--cached-only", "--node-modules-dir=manual",
    `--allow-net=${host}`, `--allow-read=${functionDir}`,
  ],
  bun: () => ["bun", "--no-install"],
};
if (!Object.hasOwn(commands, runtime ?? "")) {
  console.error(`usage: node runtimes/run.mjs <${Object.keys(commands).join("|")}> [client.mjs]`);
  process.exit(2);
}

function sendJson(res, status, body, headers = {}) {
  res.writeHead(status, { "content-type": "application/json", ...headers });
  res.end(JSON.stringify(body));
}
const unavailable = (res, headers) =>
  sendJson(res, 503, { error: { code: "CS_STORAGE_UNAVAILABLE", message: "out of reach", request_id: "req_test" } }, headers);
const drop = (res) => res.socket.destroy();
const record = { tenant: "t", namespace: "default", name: "hello", runtime: "cs-js", entry: "function.js", handler: "default", created_at_ms: 1, deleted_at_ms: null };
const detail = { function: record, aliases: [], latest_version: null };

// Lets the held log go on, once the client has its first line.
let release;
const released = new Promise((done) => {
  release = done;
});

// What the server answers in each case, which the tenant of the request names;
// n counts the requests of the case from 1 on.
const cases = {
  "get-retried": (_req, res, n) => (n === 1 ? unavailable(res) : sendJson(res, 200, detail)),
  "post-keyed": (_req, res, n) => (n === 1 ? drop(res) : sendJson(res, 201, record)),
  "post-dropped": (_req, res) => drop(res),
  "rotate-dropped": (_req, res) => drop(res),
  "post-refused": (_req, res) => unavailable(res),
  "wait-aborted": (_req, res) => unavailable(res, { "retry-after": "30" }),
  "path-escaped": (_req, res) => sendJson(res, 200, detail),
  redirect: (_req, res) => {
    res.writeHead(302, { location: "/v1/web/redirect/followed", "x-cs-answer-from": "function" });
    res.end();
  },
  logs: async (_req, res) => {
    res.writeHead(200, { "content-type": "application/x-ndjson" });
    res.write('{"offset":0,"line":"first"}\n');
    await released;
    res.end('{"offset":1,"line":"second"}\n{"eof":true,"next_cursor":"2","truncated":false}\n');
  },
  deploy: (req, res) => {
    const route = `${req.method} ${req.url.replace("/v1/tenants/deploy/namespaces/default/functions", "")}`;
    const answers = {
      "GET /hello": [404, { error: { code: "CS_NOT_FOUND", message: "no function", request_id: "req_test" } }],
      "POST ": [201, record],
      "PUT /hello/draft": [200, { draft_id: "drf_1", sha256: "9f".repeat(32), size_bytes: 10, expires_at_ms: 1 }],
      "POST /hello/versions": [201, { version: 4, sha256: "9f".repeat(32), published_at_ms: 2 }],
      "PUT /hello/aliases/prod": [200, { alias: "prod", version: 4 }],
    };
    sendJson(res, ...(answers[route] ?? [500, { unexpected: route }]));
  },
};

const received = new Map();
const server = createServer(async (req, res) => {
  // The whole body is read first, so that a dropped call had been sent.
  req.setEncoding("utf8");
  let body = "";
  for await (const chunk of req) body += chunk;
  const [, area, name] = req.url.split("?")[0].split("/");
  if (area === "received") {
    sendJson(res, 200, received.get(name) ?? []);
    return;
  }
  if (area === "release") {
    release();
    sendJson(res, 200, {});
    return;
  }
  const tenant = req.url.split("/")[3];
  const requests = received.get(tenant) ?? [];
  received.set(tenant, requests);
  requests.push({ method: req.method, url: req.url, headers: req.headers, body });
  if (!Object.hasOwn(cases, tenant)) {
    sendJson(res, 500, { unexpected: req.url });
    return;
  }
  await cases[tenant](req, res, requests.length);
});
await new Promise((done) => server.listen(0, "127.0.0.1", done));

const host = `127.0.0.1:${server.address().port}`;
const [command, ...args] = commands[runtime](host);
const child = spawn(command, [...args, resolve(client), `http://${host}`, functionDir], { stdio: "inherit", timeout: 60_000 });
child.on("error", (error) => {
  console.error(`${runtime} did not run: ${error.message}`);
});
child.on("close", (code, signal) => {
  if (signal !== null) {
    console.error(`${runtime} was stopped by ${signal}, after 60 s at most`);
  }
  process.exitCode = code === 0 ? 0 : 1;
  server.closeAllConnections();
  server.close();
});
