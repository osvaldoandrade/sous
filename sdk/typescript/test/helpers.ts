// A local HTTP server for the tests, which records what the SDK sends and
// answers as each test says.
import { createServer, type IncomingHttpHeaders, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import type { TestContext } from "node:test";
import { SousClient, type SousClientOptions } from "../src/index.js";

/** A request the server received. */
export interface Received {
  readonly method: string;
  /** The request target as it came on the wire, not decoded. */
  readonly url: string;
  /** The path of url, not decoded. */
  readonly path: string;
  readonly query: URLSearchParams;
  readonly headers: IncomingHttpHeaders;
  readonly body: Buffer;
  json(): unknown;
}

export type Handler = (request: Received, response: ServerResponse) => void | Promise<void>;

export interface TestServer {
  readonly url: string;
  readonly requests: Received[];
}

/** Starts a server for the test t, closed when it ends. */
export async function serve(t: TestContext, handler: Handler): Promise<TestServer> {
  const requests: Received[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const url = req.url ?? "/";
      const mark = url.indexOf("?");
      const body = Buffer.concat(chunks);
      const received: Received = {
        method: req.method ?? "",
        url,
        path: mark < 0 ? url : url.slice(0, mark),
        query: new URLSearchParams(mark < 0 ? "" : url.slice(mark + 1)),
        headers: req.headers,
        body,
        json: () => JSON.parse(body.toString("utf8")) as unknown,
      };
      requests.push(received);
      Promise.resolve(handler(received, res)).catch((error: unknown) => {
        res.statusCode = 599;
        res.end(String(error));
      });
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(
    () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  );
  const { port } = server.address() as AddressInfo;
  return { url: `http://127.0.0.1:${port}`, requests };
}

/** A client of the server, whose retries wait a millisecond or so. */
export function clientOf(server: TestServer, options: Partial<SousClientOptions> = {}): SousClient {
  return new SousClient({
    baseUrl: server.url,
    tenant: "acme",
    retry: { initialBackoffMs: 1, maxBackoffMs: 4 },
    ...options,
  });
}

/** Answers with JSON. */
export function sendJson(res: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}): void {
  res.writeHead(status, { "content-type": "application/json", ...headers });
  res.end(JSON.stringify(body));
}

/** Answers with the error envelope. */
export function sendError(
  res: ServerResponse,
  status: number,
  code: string,
  message: string,
  extra: { headers?: Record<string, string>; fields?: Record<string, unknown> } = {},
): void {
  sendJson(res, status, { error: { code, message, request_id: "req_test", ...extra.fields } }, extra.headers);
}

/** A function record. */
export function functionRecord(name: string, runtime = "cs-js"): Record<string, unknown> {
  return {
    tenant: "acme",
    namespace: "default",
    name,
    runtime,
    entry: runtime === "cs-python" ? "function.py" : "function.js",
    handler: "default",
    created_at_ms: 1,
    deleted_at_ms: null,
  };
}

/** An activation with the status. */
export function activation(id: string, status: string): Record<string, unknown> {
  return {
    activation_id: id,
    tenant: "acme",
    namespace: "default",
    function: "hello",
    ref: { function: "hello", alias: "prod" },
    trigger: { type: "api", source: {} },
    status,
    start_ms: 1,
    result_truncated: false,
  };
}

/** The path of the functions of the default namespace of acme. */
export const fns = "/v1/tenants/acme/namespaces/default/functions";

/** The answer to a draft upload. */
export const drafted = { draft_id: "drf_1", sha256: "9f", size_bytes: 10, expires_at_ms: 1 };

/** A control plane for a deploy of hello, which it knows when exists is true. */
export function controlPlane(exists: boolean, runtime = "cs-js"): Handler {
  return (req, res) => {
    const route = `${req.method} ${req.path}`;
    switch (route) {
      case `GET ${fns}/hello`:
        if (exists) {
          sendJson(res, 200, { function: functionRecord("hello", runtime), aliases: [], latest_version: null });
        } else {
          sendError(res, 404, "CS_NOT_FOUND", "function not found");
        }
        return;
      case `POST ${fns}`:
        sendJson(res, 201, functionRecord("hello", runtime));
        return;
      case `PUT ${fns}/hello/draft`:
        sendJson(res, 200, drafted);
        return;
      case `POST ${fns}/hello/versions`:
        sendJson(res, 201, { version: 4, sha256: "9f", published_at_ms: 2 });
        return;
      case `PUT ${fns}/hello/aliases/prod`:
        sendJson(res, 200, { alias: "prod", version: 4, updated_at_ms: 3 });
        return;
      default:
        sendError(res, 404, "CS_NOT_FOUND", `no route ${route}`);
    }
  };
}

/** A control plane that has every function, of the runtime given, and answers each step of a deploy of it. */
export function everyFunction(runtime = "cs-js"): Handler {
  return (req, res) => {
    const [name, step] = req.path.slice(fns.length + 1).split("/");
    if (req.method === "GET" && name !== undefined && step === undefined) {
      sendJson(res, 200, { function: functionRecord(decodeURIComponent(name), runtime), aliases: [], latest_version: null });
    } else if (req.method === "PUT" && step === "draft") {
      sendJson(res, 200, drafted);
    } else if (req.method === "POST" && step === "versions") {
      sendJson(res, 201, { version: 4, sha256: "9f", published_at_ms: 2 });
    } else {
      sendError(res, 404, "CS_NOT_FOUND", `no route ${req.method} ${req.path}`);
    }
  };
}

/** The capabilities the control plane gives a version whose manifest declares none. */
export const noCapabilities = { kv: { prefixes: null, ops: null }, codeq: { publish_topics: null }, http: { allow_hosts: null, timeout_ms: 0 } };

/** The whole configuration a deploy publishes: the fields given, and every other at its default. */
export function storedConfig(fields: Record<string, unknown> = {}): Record<string, unknown> {
  const given = typeof fields["authz"] === "object" && fields["authz"] !== null ? fields["authz"] : {};
  const authz = { invoke_http_roles: [], invoke_schedule_roles: [], invoke_cadence_roles: [], ...given };
  return { timeout_ms: 0, memory_mb: 0, max_concurrency: 0, env: {}, capabilities: noCapabilities, secrets: [], ...fields, authz };
}

/** The files of a draft sent as JSON, decoded, as latin1 text. */
export function draftFiles(received: Received | undefined): Record<string, string> {
  const body = received?.json() as { files: Record<string, string> };
  return Object.fromEntries(Object.entries(body.files).map(([name, b64]) => [name, Buffer.from(b64, "base64").toString("latin1")]));
}

/** Collects the items of an async iterable. */
export async function collect<T>(items: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const item of items) {
    out.push(item);
  }
  return out;
}

/** The URL of a port that nothing listens on. */
export async function closedUrl(): Promise<string> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return `http://127.0.0.1:${port}`;
}
