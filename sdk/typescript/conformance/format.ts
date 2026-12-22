// The format of the conformance suite, sous-conformance/v1, as
// sdk/conformance/README.md specifies it. The runner reads scenarios.json and
// refuses what the format does not have, so that a member added to the
// format is never ignored.

/** The version of the format that scenarios.json carries. */
export const suiteFormat = "sous-conformance/v1";

/** How long one attempt of a step may take when the step does not say. */
export const defaultTimeoutMs = 60_000;

/** A JSON value. */
export type Json = null | boolean | number | string | Json[] | JsonObject;

/** A JSON object. */
export interface JsonObject {
  [member: string]: Json;
}

/** The identities a step may act as. */
export const principals = ["default", "reader", "throttled", "admin"] as const;
export type Principal = (typeof principals)[number];

/** The values a runner gives the scenarios as `${env.<key>}`. */
export const envKeys = ["tenant", "other_tenant", "throttled_tenant", "admin_tenant"] as const;
export type EnvKey = (typeof envKeys)[number];

export interface Suite {
  format: string;
  scenarios: Scenario[];
}

export interface Scenario {
  name: string;
  description: string;
  namespace?: string;
  vars?: Record<string, string>;
  steps: Step[];
  cleanup?: Step[];
}

export interface Step {
  name?: string;
  call: string;
  as?: Principal;
  tenant?: string;
  namespace?: string;
  args?: JsonObject;
  timeout_ms?: number;
  eventually?: Eventually;
  expect?: Expect;
  save?: Record<string, string>;
}

export interface Eventually {
  timeout_ms: number;
  interval_ms: number;
}

export interface Expect {
  result?: Json;
  list?: ListExpectation;
  error?: ExpectedError;
}

export interface ListExpectation {
  count?: number;
  min_count?: number;
  contains?: Json[];
  excludes?: Json[];
}

export interface ExpectedError {
  status: number;
  code?: string;
  retry_after?: "present" | "absent";
}

/** A suite that does not follow the format. */
export class FormatError extends Error {
  override name = "FormatError";
}

/** Reads scenarios.json, and refuses another format or a member the format does not have. */
export function parseSuite(text: string): Suite {
  const value = JSON.parse(text) as unknown;
  const suite = object(value, "the suite");
  members(suite, ["format", "scenarios"], "the suite");
  if (suite["format"] !== suiteFormat) {
    throw new FormatError(`the suite is of format ${JSON.stringify(suite["format"])}, and this runner reads ${suiteFormat}`);
  }
  const scenarios = array(suite["scenarios"], "scenarios").map((s, i) => scenario(s, `scenario ${i + 1}`));
  return { format: suiteFormat, scenarios };
}

function scenario(value: unknown, where: string): Scenario {
  const s = object(value, where);
  members(s, ["name", "description", "namespace", "vars", "steps", "cleanup"], where);
  const name = string(s["name"], `${where}: name`);
  const at = `scenario ${name}`;
  const out: Scenario = {
    name,
    description: string(s["description"], `${at}: description`),
    steps: array(s["steps"], `${at}: steps`).map((st, i) => step(st, `${at}, step ${i + 1}`)),
  };
  if (s["namespace"] !== undefined) {
    out.namespace = string(s["namespace"], `${at}: namespace`);
  }
  if (s["vars"] !== undefined) {
    out.vars = strings(s["vars"], `${at}: vars`);
  }
  if (s["cleanup"] !== undefined) {
    out.cleanup = array(s["cleanup"], `${at}: cleanup`).map((st, i) => step(st, `${at}, cleanup ${i + 1}`));
  }
  if (out.steps.length === 0) {
    throw new FormatError(`${at} has no steps`);
  }
  return out;
}

function step(value: unknown, where: string): Step {
  const s = object(value, where);
  members(s, ["name", "call", "as", "tenant", "namespace", "args", "timeout_ms", "eventually", "expect", "save"], where);
  const out: Step = { call: string(s["call"], `${where}: call`) };
  if (s["name"] !== undefined) {
    out.name = string(s["name"], `${where}: name`);
  }
  if (s["as"] !== undefined) {
    const as = string(s["as"], `${where}: as`);
    if (!(principals as readonly string[]).includes(as)) {
      throw new FormatError(`${where}: as ${JSON.stringify(as)} is not one of ${principals.join(", ")}`);
    }
    out.as = as as Principal;
  }
  if (s["tenant"] !== undefined) {
    out.tenant = string(s["tenant"], `${where}: tenant`);
  }
  if (s["namespace"] !== undefined) {
    out.namespace = string(s["namespace"], `${where}: namespace`);
  }
  if (s["args"] !== undefined) {
    out.args = object(s["args"], `${where}: args`) as JsonObject;
  }
  if (s["timeout_ms"] !== undefined) {
    out.timeout_ms = count(s["timeout_ms"], `${where}: timeout_ms`);
  }
  if (s["eventually"] !== undefined) {
    const e = object(s["eventually"], `${where}: eventually`);
    members(e, ["timeout_ms", "interval_ms"], `${where}: eventually`);
    out.eventually = {
      timeout_ms: count(e["timeout_ms"], `${where}: eventually.timeout_ms`),
      interval_ms: count(e["interval_ms"], `${where}: eventually.interval_ms`),
    };
  }
  if (s["expect"] !== undefined) {
    out.expect = expect(s["expect"], `${where}: expect`);
  }
  if (s["save"] !== undefined) {
    out.save = strings(s["save"], `${where}: save`);
  }
  return out;
}

function expect(value: unknown, where: string): Expect {
  const e = object(value, where);
  members(e, ["result", "list", "error"], where);
  const out: Expect = {};
  if (e["result"] !== undefined) {
    out.result = e["result"] as Json;
  }
  if (e["list"] !== undefined) {
    const l = object(e["list"], `${where}.list`);
    members(l, ["count", "min_count", "contains", "excludes"], `${where}.list`);
    const list: ListExpectation = {};
    if (l["count"] !== undefined) {
      list.count = count(l["count"], `${where}.list.count`);
    }
    if (l["min_count"] !== undefined) {
      list.min_count = count(l["min_count"], `${where}.list.min_count`);
    }
    if (l["contains"] !== undefined) {
      list.contains = array(l["contains"], `${where}.list.contains`) as Json[];
    }
    if (l["excludes"] !== undefined) {
      list.excludes = array(l["excludes"], `${where}.list.excludes`) as Json[];
    }
    out.list = list;
  }
  if (e["error"] !== undefined) {
    const x = object(e["error"], `${where}.error`);
    members(x, ["status", "code", "retry_after"], `${where}.error`);
    const error: ExpectedError = { status: count(x["status"], `${where}.error.status`) };
    if (x["code"] !== undefined) {
      error.code = string(x["code"], `${where}.error.code`);
    }
    if (x["retry_after"] !== undefined) {
      const r = string(x["retry_after"], `${where}.error.retry_after`);
      if (r !== "present" && r !== "absent") {
        throw new FormatError(`${where}.error.retry_after is ${JSON.stringify(r)}, not present or absent`);
      }
      error.retry_after = r;
    }
    out.error = error;
  }
  return out;
}

function object(value: unknown, where: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new FormatError(`${where} is not an object`);
  }
  return value as Record<string, unknown>;
}

function array(value: unknown, where: string): unknown[] {
  if (!Array.isArray(value)) {
    throw new FormatError(`${where} is not an array`);
  }
  return value;
}

function string(value: unknown, where: string): string {
  if (typeof value !== "string") {
    throw new FormatError(`${where} is not a string`);
  }
  return value;
}

function count(value: unknown, where: string): number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0) {
    throw new FormatError(`${where} is not a whole number of 0 or more`);
  }
  return value;
}

function strings(value: unknown, where: string): Record<string, string> {
  const o = object(value, where);
  for (const [k, v] of Object.entries(o)) {
    string(v, `${where}.${k}`);
  }
  return o as Record<string, string>;
}

function members(value: Record<string, unknown>, allowed: readonly string[], where: string): void {
  for (const key of Object.keys(value)) {
    if (!allowed.includes(key)) {
      throw new FormatError(`${where} has the member ${key}, which the format does not have`);
    }
  }
}
