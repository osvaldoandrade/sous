// Every operation of the OpenAPI document has a method, under the name that
// sdk/README.md gives it.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { SousClient } from "../src/index.js";

// The tests run from dist-test/test; the package is two levels up.
const packageRoot = fileURLToPath(new URL("../../", import.meta.url));
const repositoryRoot = `${packageRoot}../../`;

// The operations that are not part of the client API, by name.
const excluded = new Set(["getMetrics", "getOpenAPIJSON", "getOpenAPIYAML"]);

const webInvoke = ["invocations.http"];

// The methods of each operation, as service.method.
const methods: Readonly<Record<string, readonly string[]>> = {
  getHealth: ["health.live"],
  getReadiness: ["health.ready"],
  getInfo: ["info.get"],
  getLoginInfo: ["auth.provider"],
  getWhoami: ["auth.whoami"],
  listNamespaces: ["namespaces.list", "namespaces.listPage"],
  createFunction: ["functions.create"],
  listFunctions: ["functions.list", "functions.listPage"],
  getFunction: ["functions.get"],
  deleteFunction: ["functions.delete"],
  uploadDraft: ["functions.uploadDraft"],
  publishVersion: ["versions.publish"],
  listVersions: ["versions.list", "versions.listPage"],
  getVersion: ["versions.get"],
  getVersionSBOM: ["versions.sbom"],
  setAlias: ["aliases.set"],
  getAlias: ["aliases.get"],
  listAliases: ["aliases.list", "aliases.listPage"],
  deleteAlias: ["aliases.delete"],
  invokeFunction: ["invocations.sync", "invocations.async"],
  listActivations: ["activations.list", "activations.listPage"],
  getActivation: ["activations.get", "invocations.wait"],
  getActivationLogs: ["logs.list", "logs.listPage", "logs.follow"],
  getActivationTree: ["activations.tree"],
  createSchedule: ["schedules.create"],
  listSchedules: ["schedules.list", "schedules.listPage"],
  getSchedule: ["schedules.get"],
  updateSchedule: ["schedules.update"],
  deleteSchedule: ["schedules.delete"],
  createWorkerBinding: ["workers.create"],
  listWorkerBindings: ["workers.list", "workers.listPage"],
  getWorkerBinding: ["workers.get"],
  updateWorkerBinding: ["workers.update"],
  deleteWorkerBinding: ["workers.delete"],
  createSubscription: ["subscriptions.create"],
  listSubscriptions: ["subscriptions.list", "subscriptions.listPage"],
  getSubscription: ["subscriptions.get"],
  updateSubscription: ["subscriptions.update"],
  deleteSubscription: ["subscriptions.delete"],
  enableSubscription: ["subscriptions.enable"],
  disableSubscription: ["subscriptions.disable"],
  getEgressPolicy: ["egress.get"],
  putEgressPolicy: ["egress.put"],
  getAuditHistory: ["audit.list", "audit.listPage"],
  rotateSigningKey: ["signingKeys.rotate"],
  getActiveSigningKey: ["signingKeys.active"],
  revokeSigningKey: ["signingKeys.revoke"],
  invokeWebGet: webInvoke,
  invokeWebPost: webInvoke,
  invokeWebPut: webInvoke,
  invokeWebPatch: webInvoke,
  invokeWebDelete: webInvoke,
  invokeWebPathGet: webInvoke,
  invokeWebPathPost: webInvoke,
  invokeWebPathPut: webInvoke,
  invokeWebPathPatch: webInvoke,
  invokeWebPathDelete: webInvoke,
};

const client = new SousClient({ baseUrl: "http://localhost:8080", tenant: "acme" });

function isMethod(qualified: string): boolean {
  const [service = "", method = ""] = qualified.split(".");
  const target: unknown = (client as unknown as Record<string, unknown>)[service];
  return typeof target === "object" && target !== null && typeof (target as Record<string, unknown>)[method] === "function";
}

function operationIds(): string[] {
  const document = JSON.parse(readFileSync(`${repositoryRoot}api/openapi/openapi.json`, "utf8")) as {
    paths: Record<string, Record<string, { operationId?: string }>>;
  };
  const ids: string[] = [];
  for (const item of Object.values(document.paths)) {
    for (const operation of Object.values(item)) {
      if (typeof operation === "object" && operation !== null && typeof operation.operationId === "string") {
        ids.push(operation.operationId);
      }
    }
  }
  return ids;
}

test("every operation of the OpenAPI document has a method", () => {
  const ids = operationIds();
  assert.ok(ids.length >= 59, `read only ${ids.length} operations`);
  const missing = ids.filter((id) => !excluded.has(id) && (methods[id] ?? []).length === 0);
  assert.deepEqual(missing, [], "operations without a method");
  const absent = ids.flatMap((id) => (methods[id] ?? []).filter((m) => !isMethod(m)).map((m) => `${id}: ${m}`));
  assert.deepEqual(absent, [], "methods the client does not have");
  const stale = Object.keys(methods).filter((id) => !ids.includes(id));
  assert.deepEqual(stale, [], "operations the document no longer has");
  for (const id of excluded) {
    assert.ok(ids.includes(id), `the exclusion ${id} names no operation`);
  }
});

// Service and method names in sdk/README.md are Go's; TypeScript writes them
// in camelCase: SigningKeys is signingKeys, ListPage listPage, SBOM sbom.
function camelCase(name: string): string {
  return name === name.toUpperCase() ? name.toLowerCase() : name.charAt(0).toLowerCase() + name.slice(1);
}

test("every method of the design in sdk/README.md exists, in camelCase", () => {
  const readme = readFileSync(`${repositoryRoot}sdk/README.md`, "utf8");
  const section = readme.slice(readme.indexOf("## Services and methods"));
  let service = "";
  const named: string[] = [];
  for (const line of section.split("\n")) {
    const cells = line.split("|").map((cell) => cell.trim());
    if (cells.length < 5 || cells[1] === "Service" || (cells[2] ?? "").startsWith("---")) {
      continue;
    }
    const serviceCell = /^`(\w+)`$/.exec(cells[1] ?? "");
    if (serviceCell?.[1] !== undefined) {
      service = camelCase(serviceCell[1]);
    }
    for (const match of (cells[2] ?? "").matchAll(/`(\w+)`/g)) {
      named.push(`${service}.${camelCase(match[1] ?? "")}`);
    }
  }
  assert.ok(named.length >= 61, `read only ${named.length} methods from sdk/README.md`);
  assert.deepEqual(
    named.filter((m) => !isMethod(m)),
    [],
    "methods of sdk/README.md the client does not have",
  );
});
