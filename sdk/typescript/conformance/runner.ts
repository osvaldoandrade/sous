// Runs a scenario of the conformance suite with the SDK, as
// sdk/conformance/README.md, "Running a scenario", says.
import { randomInt } from "node:crypto";
import { SousApiError, type SousClient } from "../src/index.js";
import { defaultTimeoutMs, envKeys, type EnvKey, type Expect, type Json, type JsonObject, type Principal, type Scenario, type Step } from "./format.js";
import { checkList, matches, valueAt } from "./match.js";
import { methods as allMethods, type Method } from "./methods.js";
import { MissingVariableError, ValueError, evaluate, evaluateString, evaluateTemplate } from "./values.js";

/** What every scenario of a run is given. */
export interface RunContext {
  /** The client of each principal. */
  readonly clients: Readonly<Record<Principal, SousClient>>;
  /** The values of ${env.*}. */
  readonly env: Readonly<Record<EnvKey, string>>;
  /** The directory of the fixtures of the suite. */
  readonly fixturesDir: string;
  /** Makes the ${run} of a scenario. Default: 8 random characters from a-z0-9. */
  readonly runToken?: () => string;
  /** The methods by name. Default: every method of the suite. */
  readonly methods?: Readonly<Record<string, Method>>;
}

/** How a scenario went. */
export interface ScenarioReport {
  readonly name: string;
  readonly passed: boolean;
  /** What went wrong: the step that failed, and the cleanup steps that failed. */
  readonly problems: readonly string[];
}

/** The outcome of one attempt of a step. */
export type Outcome =
  | { readonly kind: "result"; readonly value: Json }
  | { readonly kind: "error"; readonly status: number; readonly code: string; readonly retryAfter: number | undefined }
  | { readonly kind: "failure"; readonly message: string };

interface Prepared {
  readonly method: Method;
  readonly client: SousClient;
  readonly args: JsonObject;
  readonly expect: Expect | undefined;
  readonly timeoutMs: number;
}

const tokenAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789";

/** Runs the steps of a scenario, then its cleanup, whatever happened. */
export async function runScenario(scenario: Scenario, context: RunContext): Promise<ScenarioReport> {
  const problems: string[] = [];
  const vars = new Map<string, Json>();
  vars.set("run", (context.runToken ?? randomToken)());
  for (const key of envKeys) {
    vars.set(`env.${key}`, context.env[key]);
  }
  let passed = true;
  try {
    // A var is computed from the run and the environment only.
    const base = new Map(vars);
    for (const [name, template] of Object.entries(scenario.vars ?? {})) {
      vars.set(name, evaluateTemplate(template, base));
    }
  } catch (error) {
    passed = false;
    problems.push(`vars: ${messageOf(error)}`);
  }
  if (passed) {
    for (const [i, step] of scenario.steps.entries()) {
      const problem = await runStep(step, `step ${i + 1} (${label(step)})`, scenario, vars, context);
      if (problem !== undefined) {
        passed = false;
        problems.push(problem);
        break;
      }
    }
  }
  for (const [i, step] of (scenario.cleanup ?? []).entries()) {
    const problem = await runCleanup(step, `cleanup ${i + 1} (${label(step)})`, scenario, vars, context);
    if (problem !== undefined) {
      // When the steps failed, a cleanup that fails is only reported.
      passed = false;
      problems.push(problem);
    }
  }
  return { name: scenario.name, passed, problems };
}

/** Runs one step: its attempts, until one meets the expectation, then its saves. Returns what went wrong. */
async function runStep(step: Step, where: string, scenario: Scenario, vars: Map<string, Json>, context: RunContext): Promise<string | undefined> {
  let prepared: Prepared;
  try {
    prepared = prepare(step, scenario, vars, context);
  } catch (error) {
    return `${where}: ${messageOf(error)}`;
  }
  const first = Date.now();
  let outcome: Outcome;
  for (;;) {
    outcome = await attempt(prepared, context);
    const verdict = judge(outcome, prepared.expect);
    if (verdict === undefined) {
      break;
    }
    if (step.eventually === undefined || Date.now() - first >= step.eventually.timeout_ms) {
      return `${where}: ${verdict}`;
    }
    await pause(step.eventually.interval_ms);
  }
  const saves = Object.entries(step.save ?? {});
  if (saves.length > 0 && outcome.kind !== "result") {
    return `${where}: there is no result to save from: ${describe(outcome)}`;
  }
  for (const [name, path] of saves) {
    try {
      vars.set(name, valueAt(outcome.kind === "result" ? outcome.value : null, path));
    } catch (error) {
      return `${where}: save ${name}: ${messageOf(error)}; got ${describe(outcome)}`;
    }
  }
  return undefined;
}

/**
 * Runs one cleanup step. It passes on a result and on a 404, and is skipped
 * when it names a variable that no step saved. Returns what went wrong.
 */
async function runCleanup(step: Step, where: string, scenario: Scenario, vars: Map<string, Json>, context: RunContext): Promise<string | undefined> {
  let prepared: Prepared;
  try {
    prepared = prepare(step, scenario, vars, context);
  } catch (error) {
    return error instanceof MissingVariableError ? undefined : `${where}: ${messageOf(error)}`;
  }
  const outcome = await attempt({ ...prepared, expect: undefined }, context);
  if (outcome.kind === "result" || (outcome.kind === "error" && outcome.status === 404)) {
    return undefined;
  }
  return `${where}: ${describe(outcome)}`;
}

// The client, the arguments and the expectation of a step, with its
// templates evaluated and its generators made, once for all its attempts.
function prepare(step: Step, scenario: Scenario, vars: Map<string, Json>, context: RunContext): Prepared {
  const method = (context.methods ?? allMethods)[step.call];
  if (method === undefined) {
    throw new ValueError(`the runner has no method ${step.call}`);
  }
  let client = context.clients[step.as ?? "default"];
  if (step.tenant !== undefined) {
    client = client.withTenant(evaluateString(step.tenant, vars, "tenant"));
  }
  const namespace = step.namespace ?? scenario.namespace;
  if (namespace !== undefined) {
    client = client.withNamespace(evaluateString(namespace, vars, "namespace"));
  }
  const args = evaluate(step.args ?? {}, vars, { fixturesDir: context.fixturesDir });
  if (args === null || typeof args !== "object" || Array.isArray(args)) {
    throw new ValueError("args is not an object");
  }
  checkArgs(step.call, method, args);
  return {
    method,
    client,
    args,
    expect: step.expect === undefined ? undefined : (evaluate(step.expect as unknown as Json, vars) as Expect),
    timeoutMs: step.timeout_ms ?? defaultTimeoutMs,
  };
}

// The arguments must be those of the method, and a query must hold only its parameters.
function checkArgs(call: string, method: Method, args: JsonObject): void {
  for (const declared of method.args) {
    if (!declared.endsWith("?") && args[declared] === undefined) {
      throw new ValueError(`${call} needs the argument ${declared}`);
    }
  }
  for (const name of Object.keys(args)) {
    if (!method.args.includes(name) && !method.args.includes(`${name}?`)) {
      throw new ValueError(`${name} is not an argument of ${call}, whose arguments are ${method.args.join(", ") || "none"}`);
    }
  }
  const query = args["query"];
  if (query !== undefined && !method.query.includes("*")) {
    if (query === null || typeof query !== "object" || Array.isArray(query)) {
      throw new ValueError("query is not an object");
    }
    for (const name of Object.keys(query)) {
      if (!method.query.includes(name)) {
        throw new ValueError(`${name} is not a query parameter of ${call}, whose parameters are ${method.query.join(", ") || "none"}`);
      }
    }
  }
}

/** Makes one attempt of a call, cancelled after its timeout, and says how it went. */
async function attempt(prepared: Prepared, context: Pick<RunContext, "fixturesDir">): Promise<Outcome> {
  const controller = new AbortController();
  const timedOut = new Promise<never>((_resolve, reject) => {
    controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
  });
  timedOut.catch(() => undefined);
  const timer = setTimeout(() => controller.abort(new Error(`the attempt took longer than ${prepared.timeoutMs} ms`)), prepared.timeoutMs);
  try {
    const call = prepared.method.call({ client: prepared.client, args: prepared.args, signal: controller.signal, fixturesDir: context.fixturesDir });
    // A call that does not end with its signal still ends the attempt.
    const value = await Promise.race([call, timedOut]);
    return { kind: "result", value };
  } catch (error) {
    if (error instanceof SousApiError) {
      return { kind: "error", status: error.status, code: error.code, retryAfter: error.retryAfter };
    }
    if (controller.signal.aborted) {
      return { kind: "failure", message: `the attempt took longer than ${prepared.timeoutMs} ms` };
    }
    return { kind: "failure", message: messageOf(error) };
  } finally {
    clearTimeout(timer);
  }
}

/** Whether an outcome meets an expectation: undefined when it does, what is wrong otherwise. */
export function judge(outcome: Outcome, expect: Expect | undefined): string | undefined {
  try {
    if (expect?.error !== undefined) {
      const wanted = expect.error;
      const hasRetryAfter = outcome.kind === "error" && outcome.retryAfter !== undefined && outcome.retryAfter > 0;
      const meets =
        outcome.kind === "error" &&
        outcome.status === wanted.status &&
        (wanted.code === undefined || outcome.code === wanted.code) &&
        (wanted.retry_after === undefined || hasRetryAfter === (wanted.retry_after === "present"));
      return meets ? undefined : `expected the API error ${compact(wanted)}; got ${describe(outcome)}`;
    }
    if (outcome.kind !== "result") {
      return `expected a result; got ${describe(outcome)}`;
    }
    if (expect?.result !== undefined && !matches(outcome.value, expect.result)) {
      return `expected a result that matches ${compact(expect.result)}; got ${describe(outcome)}`;
    }
    if (expect?.list !== undefined) {
      const problem = checkList(outcome.value, expect.list);
      if (problem !== undefined) {
        return `${problem}; got ${describe(outcome)}`;
      }
    }
    return undefined;
  } catch (error) {
    return `the expectation cannot be checked: ${messageOf(error)}`;
  }
}

/** An outcome as a report names it. */
export function describe(outcome: Outcome): string {
  switch (outcome.kind) {
    case "result":
      return `the result ${compact(outcome.value)}`;
    case "error":
      return `the API error ${outcome.status} ${outcome.code}, ${outcome.retryAfter === undefined ? "without Retry-After" : `Retry-After ${outcome.retryAfter} ms`}`;
    case "failure":
      return `a failure: ${outcome.message}`;
  }
}

// What a report shows of a value: its JSON on one line, cut when it is long.
function compact(value: unknown): string {
  const text = JSON.stringify(value) ?? "undefined";
  return text.length > 2000 ? `${text.slice(0, 2000)}...` : text;
}

function label(step: Step): string {
  return step.name === undefined ? step.call : `${step.name}, ${step.call}`;
}

function messageOf(error: unknown): string {
  const text = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
  return text.replace(/\s*\n\s*/g, " ");
}

function pause(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function randomToken(): string {
  let token = "";
  for (let i = 0; i < 8; i++) {
    token += tokenAlphabet[randomInt(tokenAlphabet.length)];
  }
  return token;
}
