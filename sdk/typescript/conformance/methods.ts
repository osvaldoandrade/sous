// The methods of the conformance suite, each a call of this SDK. The
// arguments and the query of each are those of the table of methods of
// sdk/conformance/README.md, which a test holds this file to; the result is
// what the SDK returns, as the JSON of the wire.
import { join } from "node:path";
import type {
  CreateFunctionRequest,
  CreateScheduleRequest,
  CreateSubscriptionRequest,
  CreateWorkerBindingRequest,
  InvokeRequest,
  PageOptions,
  PublishVersionRequest,
  PutEgressPolicyRequest,
  SousClient,
  UpdateScheduleRequest,
  UpdateSubscriptionRequest,
  VersionConfig,
} from "../src/index.js";
import { deploy } from "../src/node/index.js";
import type { Json, JsonObject } from "./format.js";
import { ValueError } from "./values.js";

/** One call of a method: the client of the step and its evaluated arguments. */
export interface MethodCall {
  readonly client: SousClient;
  readonly args: JsonObject;
  /** Ends the attempt at its timeout. */
  readonly signal: AbortSignal;
  /** The directory of the fixtures of the suite. */
  readonly fixturesDir: string;
}

/** A method of the suite. */
export interface Method {
  /** Its arguments; a name that ends in ? is optional. */
  readonly args: readonly string[];
  /** The parameters its query may hold; * for any. */
  readonly query: readonly string[];
  /** Makes the call, and returns its result as the JSON of the wire. */
  call(c: MethodCall): Promise<Json>;
}

const page = ["limit", "cursor"];
const activationQuery = ["namespace", "function", "status", "since", "until", "limit"];
const auditQuery = ["since", "actor", "action", "limit"];

/** Every method of the suite, by its name. */
export const methods: Readonly<Record<string, Method>> = {
  "health.live": { args: [], query: [], call: async (c) => wire(await c.client.health.live({ signal: c.signal })) },
  "health.ready": { args: [], query: [], call: async (c) => wire(await c.client.health.ready({ signal: c.signal })) },
  "info.get": { args: [], query: [], call: async (c) => wire(await c.client.info.get({ signal: c.signal })) },
  "auth.provider": { args: [], query: [], call: async (c) => wire(await c.client.auth.provider({ signal: c.signal })) },
  "auth.whoami": { args: [], query: [], call: async (c) => wire(await c.client.auth.whoami({ signal: c.signal })) },

  "namespaces.list": {
    args: ["query?"],
    query: ["limit"],
    call: async (c) => wire(await every(c.client.namespaces.list(pageOptions(c)))),
  },
  "namespaces.listPage": {
    args: ["query?"],
    query: page,
    call: async (c) => wire(await c.client.namespaces.listPage(pageOptions(c))),
  },

  "functions.create": {
    args: ["body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.functions.create(body<CreateFunctionRequest>(c), writeOptions(c))),
  },
  "functions.list": {
    args: ["query?"],
    query: ["limit"],
    call: async (c) => wire(await every(c.client.functions.list(pageOptions(c)))),
  },
  "functions.listPage": {
    args: ["query?"],
    query: page,
    call: async (c) => wire(await c.client.functions.listPage(pageOptions(c))),
  },
  "functions.get": {
    args: ["function"],
    query: [],
    call: async (c) => wire(await c.client.functions.get(text(c, "function"), { signal: c.signal })),
  },
  "functions.delete": {
    args: ["function"],
    query: [],
    call: async (c) => wire(await c.client.functions.delete(text(c, "function"), { signal: c.signal })),
  },
  "functions.uploadDraft": {
    args: ["function", "body", "idempotency_key?"],
    query: [],
    call: async (c) => {
      // The body is the wire's: each file in base64. The SDK takes the bytes.
      const files: Record<string, Uint8Array> = {};
      for (const [name, encoded] of Object.entries(object(object(c.args, "body"), "files"))) {
        if (typeof encoded !== "string") {
          throw new ValueError(`body.files.${name} is not a string of base64`);
        }
        files[name] = new Uint8Array(Buffer.from(encoded, "base64"));
      }
      return wire(await c.client.functions.uploadDraft(text(c, "function"), { files }, writeOptions(c)));
    },
  },
  "functions.deploy": {
    args: ["fixture", "function?", "alias?", "config?"],
    query: [],
    call: async (c) => {
      const fixture = text(c, "fixture");
      if (fixture.includes("/") || fixture.startsWith(".")) {
        throw new ValueError(`${JSON.stringify(fixture)} is not the name of a fixture`);
      }
      const config = c.args["config"] === undefined ? undefined : (object(c.args, "config") as VersionConfig);
      const result = await deploy(c.client, join(c.fixturesDir, fixture), {
        // Without one, the SDK names the function.
        name: optionalText(c, "function"),
        alias: optionalText(c, "alias"),
        config,
        signal: c.signal,
      });
      return wire(result.version);
    },
  },

  "versions.publish": {
    args: ["function", "body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.versions.publish(text(c, "function"), body<PublishVersionRequest>(c), writeOptions(c))),
  },
  "versions.list": {
    args: ["function", "query?"],
    query: ["limit"],
    call: async (c) => wire(await every(c.client.versions.list(text(c, "function"), pageOptions(c)))),
  },
  "versions.listPage": {
    args: ["function", "query?"],
    query: page,
    call: async (c) => wire(await c.client.versions.listPage(text(c, "function"), pageOptions(c))),
  },
  "versions.get": {
    args: ["function", "version"],
    query: [],
    call: async (c) => wire(await c.client.versions.get(text(c, "function"), integer(c, "version"), { signal: c.signal })),
  },
  "versions.sbom": {
    args: ["function", "version"],
    query: [],
    call: async (c) => {
      const document = await c.client.versions.sbom(text(c, "function"), integer(c, "version"), { signal: c.signal });
      return JSON.parse(document) as Json;
    },
  },

  "aliases.set": {
    args: ["function", "alias", "body", "idempotency_key?"],
    query: [],
    call: async (c) => {
      const version = object(c.args, "body")["version"];
      if (typeof version !== "number") {
        throw new ValueError("body.version is not a number");
      }
      return wire(await c.client.aliases.set(text(c, "function"), text(c, "alias"), version, writeOptions(c)));
    },
  },
  "aliases.get": {
    args: ["function", "alias"],
    query: [],
    call: async (c) => wire(await c.client.aliases.get(text(c, "function"), text(c, "alias"), { signal: c.signal })),
  },
  "aliases.list": {
    args: ["function", "query?"],
    query: ["limit"],
    call: async (c) => wire(await every(c.client.aliases.list(text(c, "function"), pageOptions(c)))),
  },
  "aliases.listPage": {
    args: ["function", "query?"],
    query: page,
    call: async (c) => wire(await c.client.aliases.listPage(text(c, "function"), pageOptions(c))),
  },
  "aliases.delete": {
    args: ["function", "alias"],
    query: [],
    call: async (c) => wire(await c.client.aliases.delete(text(c, "function"), text(c, "alias"), { signal: c.signal })),
  },

  "invocations.sync": {
    args: ["function", "body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.invocations.sync(text(c, "function"), body<InvokeRequest>(c), writeOptions(c))),
  },
  "invocations.async": {
    args: ["function", "body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.invocations.async(text(c, "function"), body<InvokeRequest>(c), writeOptions(c))),
  },
  "invocations.wait": {
    args: ["activation_id"],
    query: [],
    call: async (c) => wire(await c.client.invocations.wait(text(c, "activation_id"), { signal: c.signal })),
  },
  "invocations.http": {
    args: ["function", "ref", "method", "subpath?", "query?", "headers?", "body?", "idempotency_key?"],
    query: ["*"],
    call: async (c) => {
      const query = c.args["query"] === undefined ? undefined : scalars(object(c.args, "query"), "query");
      const headers = c.args["headers"] === undefined ? undefined : strings(object(c.args, "headers"), "headers");
      const response = await c.client.invocations.http(text(c, "function"), text(c, "ref"), {
        method: text(c, "method"),
        path: optionalText(c, "subpath"),
        query,
        headers,
        body: optionalText(c, "body"),
        idempotencyKey: optionalText(c, "idempotency_key"),
        signal: c.signal,
      });
      // The headers by their names in lower case; the values of a header
      // that comes more than once joined by ", ".
      const answered: Record<string, string> = {};
      response.headers.forEach((value, name) => {
        const before = answered[name];
        answered[name] = before === undefined ? value : `${before}, ${value}`;
      });
      return { status: response.status, headers: answered, body: await response.text() };
    },
  },

  "activations.list": {
    args: ["query?"],
    query: activationQuery,
    call: async (c) => wire(await every(c.client.activations.list(activationFilter(c)))),
  },
  "activations.listPage": {
    args: ["query?"],
    query: [...activationQuery, "cursor"],
    call: async (c) => wire(await c.client.activations.listPage(activationFilter(c))),
  },
  "activations.get": {
    args: ["activation_id"],
    query: [],
    call: async (c) => wire(await c.client.activations.get(text(c, "activation_id"), { signal: c.signal })),
  },
  "activations.tree": {
    args: ["activation_id"],
    query: [],
    call: async (c) => wire(await c.client.activations.tree(text(c, "activation_id"), { signal: c.signal })),
  },

  "logs.list": {
    args: ["activation_id", "query?"],
    query: ["limit"],
    call: async (c) => {
      const entries = await every(c.client.logs.list(text(c, "activation_id"), pageOptions(c)));
      return entries.map((entry) => entry.line);
    },
  },
  "logs.listPage": {
    args: ["activation_id", "query?"],
    query: page,
    call: async (c) => wire(await c.client.logs.listPage(text(c, "activation_id"), pageOptions(c))),
  },
  "logs.follow": {
    args: ["activation_id"],
    query: [],
    call: async (c) => wire(await every(c.client.logs.follow(text(c, "activation_id"), { signal: c.signal }))),
  },

  "schedules.create": {
    args: ["body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.schedules.create(body<CreateScheduleRequest>(c), writeOptions(c))),
  },
  "schedules.list": {
    args: ["query?"],
    query: ["limit"],
    call: async (c) => wire(await every(c.client.schedules.list(pageOptions(c)))),
  },
  "schedules.listPage": {
    args: ["query?"],
    query: page,
    call: async (c) => wire(await c.client.schedules.listPage(pageOptions(c))),
  },
  "schedules.get": {
    args: ["name"],
    query: [],
    call: async (c) => wire(await c.client.schedules.get(text(c, "name"), { signal: c.signal })),
  },
  "schedules.update": {
    args: ["name", "body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.schedules.update(text(c, "name"), body<UpdateScheduleRequest>(c), writeOptions(c))),
  },
  "schedules.delete": {
    args: ["name"],
    query: [],
    call: async (c) => wire(await c.client.schedules.delete(text(c, "name"), { signal: c.signal })),
  },

  "workers.create": {
    args: ["body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.workers.create(body<CreateWorkerBindingRequest>(c), writeOptions(c))),
  },
  "workers.list": {
    args: ["query?"],
    query: ["limit"],
    call: async (c) => wire(await every(c.client.workers.list(pageOptions(c)))),
  },
  "workers.listPage": {
    args: ["query?"],
    query: page,
    call: async (c) => wire(await c.client.workers.listPage(pageOptions(c))),
  },
  "workers.get": {
    args: ["name"],
    query: [],
    call: async (c) => wire(await c.client.workers.get(text(c, "name"), { signal: c.signal })),
  },
  "workers.update": {
    args: ["name", "body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.workers.update(text(c, "name"), body<CreateWorkerBindingRequest>(c), writeOptions(c))),
  },
  "workers.delete": {
    args: ["name"],
    query: [],
    call: async (c) => wire(await c.client.workers.delete(text(c, "name"), { signal: c.signal })),
  },

  "subscriptions.create": {
    args: ["body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.subscriptions.create(body<CreateSubscriptionRequest>(c), writeOptions(c))),
  },
  "subscriptions.list": {
    args: ["query?"],
    query: ["limit"],
    call: async (c) => wire(await every(c.client.subscriptions.list(pageOptions(c)))),
  },
  "subscriptions.listPage": {
    args: ["query?"],
    query: page,
    call: async (c) => wire(await c.client.subscriptions.listPage(pageOptions(c))),
  },
  "subscriptions.get": {
    args: ["name"],
    query: [],
    call: async (c) => wire(await c.client.subscriptions.get(text(c, "name"), { signal: c.signal })),
  },
  "subscriptions.update": {
    args: ["name", "body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.subscriptions.update(text(c, "name"), body<UpdateSubscriptionRequest>(c), writeOptions(c))),
  },
  "subscriptions.delete": {
    args: ["name"],
    query: [],
    call: async (c) => wire(await c.client.subscriptions.delete(text(c, "name"), { signal: c.signal })),
  },
  "subscriptions.enable": {
    args: ["name", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.subscriptions.enable(text(c, "name"), writeOptions(c))),
  },
  "subscriptions.disable": {
    args: ["name", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.subscriptions.disable(text(c, "name"), writeOptions(c))),
  },

  "egress.get": { args: [], query: [], call: async (c) => wire(await c.client.egress.get({ signal: c.signal })) },
  "egress.put": {
    args: ["body", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.egress.put(body<PutEgressPolicyRequest>(c), writeOptions(c))),
  },

  "audit.list": {
    args: ["query?"],
    query: auditQuery,
    call: async (c) => wire(await every(c.client.audit.list(auditFilter(c)))),
  },
  "audit.listPage": {
    args: ["query?"],
    query: [...auditQuery, "cursor"],
    call: async (c) => wire(await c.client.audit.listPage(auditFilter(c))),
  },

  "signingKeys.rotate": { args: [], query: [], call: async (c) => wire(await c.client.signingKeys.rotate({ signal: c.signal })) },
  "signingKeys.active": { args: [], query: [], call: async (c) => wire(await c.client.signingKeys.active({ signal: c.signal })) },
  "signingKeys.revoke": {
    args: ["kid", "idempotency_key?"],
    query: [],
    call: async (c) => wire(await c.client.signingKeys.revoke(text(c, "kid"), writeOptions(c))),
  },
};

/** What the SDK returned, as the JSON of the wire: members it left undefined are absent, and nothing is null. */
function wire(value: unknown): Json {
  return value === undefined ? null : (JSON.parse(JSON.stringify(value)) as Json);
}

async function every<T>(items: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const item of items) {
    out.push(item);
  }
  return out;
}

function text(c: MethodCall, name: string): string {
  const value = c.args[name];
  if (typeof value !== "string") {
    throw new ValueError(`the argument ${name} is not a string`);
  }
  return value;
}

function optionalText(c: MethodCall, name: string): string | undefined {
  return c.args[name] === undefined ? undefined : text(c, name);
}

function integer(c: MethodCall, name: string): number {
  const value = c.args[name];
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new ValueError(`the argument ${name} is not an integer`);
  }
  return value;
}

function object(from: JsonObject, name: string): JsonObject {
  const value = from[name];
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new ValueError(`${name} is not an object`);
  }
  return value;
}

// The body of a request, as the wire has it, for the SDK's request type.
function body<T>(c: MethodCall): T {
  return object(c.args, "body") as T;
}

function writeOptions(c: MethodCall): { signal: AbortSignal; idempotencyKey: string | undefined } {
  return { signal: c.signal, idempotencyKey: optionalText(c, "idempotency_key") };
}

function query(c: MethodCall): JsonObject {
  return c.args["query"] === undefined ? {} : object(c.args, "query");
}

function pageOptions(c: MethodCall): PageOptions {
  const q = query(c);
  return { limit: queryNumber(q, "limit"), cursor: queryText(q, "cursor"), signal: c.signal };
}

function activationFilter(c: MethodCall) {
  const q = query(c);
  return {
    ...pageOptions(c),
    namespace: queryText(q, "namespace"),
    function: queryText(q, "function"),
    status: queryText(q, "status"),
    since: queryNumber(q, "since"),
    until: queryNumber(q, "until"),
  };
}

function auditFilter(c: MethodCall) {
  const q = query(c);
  return { ...pageOptions(c), since: queryNumber(q, "since"), actor: queryText(q, "actor"), action: queryText(q, "action") };
}

// A query parameter is a string or a number.
function queryText(q: JsonObject, name: string): string | undefined {
  const value = q[name];
  if (value === undefined) {
    return undefined;
  }
  if (typeof value === "string" || typeof value === "number") {
    return String(value);
  }
  throw new ValueError(`the query parameter ${name} is not a string or a number`);
}

function queryNumber(q: JsonObject, name: string): number | undefined {
  const value = queryText(q, name);
  if (value === undefined) {
    return undefined;
  }
  const n = Number(value);
  if (value.trim() === "" || !Number.isFinite(n)) {
    throw new ValueError(`the query parameter ${name} is not a number: ${JSON.stringify(value)}`);
  }
  return n;
}

function scalars(from: JsonObject, name: string): Record<string, string | number> {
  const out: Record<string, string | number> = {};
  for (const [key, value] of Object.entries(from)) {
    if (typeof value !== "string" && typeof value !== "number") {
      throw new ValueError(`${name}.${key} is not a string or a number`);
    }
    out[key] = value;
  }
  return out;
}

function strings(from: JsonObject, name: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [key, value] of Object.entries(from)) {
    if (typeof value !== "string") {
      throw new ValueError(`${name}.${key} is not a string`);
    }
    out[key] = value;
  }
  return out;
}
