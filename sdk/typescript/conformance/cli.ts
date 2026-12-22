// The conformance runner of the TypeScript SDK: it runs the scenarios of
// sdk/conformance against the Sous that the environment names, one after the
// other, and writes PASS <name> or FAIL <name>: <reason> for each.
import { readFileSync } from "node:fs";
import { isAbsolute } from "node:path";
import { ApiKeyTokenSource, SousClient } from "../src/index.js";
import { parseSuite, type EnvKey, type Principal, type Scenario } from "./format.js";
import { runScenario } from "./runner.js";

/** What a run is given. */
export interface RunOptions {
  /** The environment: the variables of sdk/conformance/README.md. */
  readonly env: Readonly<Record<string, string | undefined>>;
  /** scenarios.json, when SOUS_CONFORMANCE_SUITE does not name it. */
  readonly suitePath: string;
  /** The directory of the fixtures, when SOUS_CONFORMANCE_FIXTURES does not name it. */
  readonly fixturesDir: string;
  /** Writes a line of the report. */
  readonly write: (line: string) => void;
  /** Writes why the run could not start. */
  readonly warn: (line: string) => void;
  /** Makes the ${run} of a scenario; for tests. */
  readonly runToken?: () => string;
}

// The variables a run needs.
const required = [
  "SOUS_CONFORMANCE_BASE_URL",
  "SOUS_CONFORMANCE_GATEWAY_URL",
  "SOUS_STACK_TENANT",
  "SOUS_STACK_LOGIN_CREDENTIAL",
  "SOUS_STACK_READER_CREDENTIAL",
  "SOUS_STACK_OTHER_TENANT",
  "SOUS_STACK_THROTTLED_TENANT",
  "SOUS_STACK_THROTTLED_CREDENTIAL",
  "SOUS_STACK_ADMIN_TENANT",
  "SOUS_STACK_ADMIN_CREDENTIAL",
] as const;

/**
 * Runs the suite and returns the exit code: 0 when every scenario passed, 1
 * when one failed, and 2 when the run could not start, such as for a
 * variable that is missing: a suite that did not run proves nothing.
 */
export async function runConformance(options: RunOptions): Promise<number> {
  const env = options.env;
  const missing = required.filter((name) => (env[name] ?? "").trim() === "");
  if (missing.length > 0) {
    options.warn(`the conformance runner needs ${missing.join(", ")}: hack/stack/stack.sh env gives the SOUS_STACK_ ones`);
    return 2;
  }
  // The paths of the suite: those the environment names, or those of the
  // repository, which the runner finds from where it is.
  const suitePath = pathFrom(env, "SOUS_CONFORMANCE_SUITE") ?? options.suitePath;
  const fixturesDir = pathFrom(env, "SOUS_CONFORMANCE_FIXTURES") ?? options.fixturesDir;
  for (const [name, path] of [
    ["SOUS_CONFORMANCE_SUITE", suitePath],
    ["SOUS_CONFORMANCE_FIXTURES", fixturesDir],
  ] as const) {
    if (!isAbsolute(path)) {
      options.warn(`${name} must be an absolute path, got ${JSON.stringify(path)}`);
      return 2;
    }
  }
  let scenarios: Scenario[];
  try {
    scenarios = parseSuite(readFileSync(suitePath, "utf8")).scenarios;
  } catch (error) {
    options.warn(`cannot read the suite ${suitePath}: ${error instanceof Error ? error.message : String(error)}`);
    return 2;
  }
  const filter = env["SOUS_CONFORMANCE_RUN"] ?? "";
  if (filter !== "") {
    let pattern: RegExp;
    try {
      pattern = new RegExp(filter);
    } catch (error) {
      options.warn(`SOUS_CONFORMANCE_RUN is not a regular expression: ${error instanceof Error ? error.message : String(error)}`);
      return 2;
    }
    scenarios = scenarios.filter((s) => pattern.test(s.name));
    if (scenarios.length === 0) {
      options.warn(`no scenario matches SOUS_CONFORMANCE_RUN=${filter}`);
      return 2;
    }
  }

  const baseUrl = value(env, "SOUS_CONFORMANCE_BASE_URL");
  const gatewayUrl = value(env, "SOUS_CONFORMANCE_GATEWAY_URL");
  const client = (tenantVariable: string, credentialVariable: string): SousClient =>
    new SousClient({
      baseUrl,
      gatewayUrl,
      tenant: value(env, tenantVariable),
      tokenSource: new ApiKeyTokenSource({ apiKey: value(env, credentialVariable), baseUrl }),
    });
  let clients: Record<Principal, SousClient>;
  try {
    clients = {
      default: client("SOUS_STACK_TENANT", "SOUS_STACK_LOGIN_CREDENTIAL"),
      reader: client("SOUS_STACK_TENANT", "SOUS_STACK_READER_CREDENTIAL"),
      throttled: client("SOUS_STACK_THROTTLED_TENANT", "SOUS_STACK_THROTTLED_CREDENTIAL"),
      admin: client("SOUS_STACK_ADMIN_TENANT", "SOUS_STACK_ADMIN_CREDENTIAL"),
    };
  } catch (error) {
    options.warn(`cannot make the clients: ${error instanceof Error ? error.message : String(error)}`);
    return 2;
  }
  const envValues: Record<EnvKey, string> = {
    tenant: value(env, "SOUS_STACK_TENANT"),
    other_tenant: value(env, "SOUS_STACK_OTHER_TENANT"),
    throttled_tenant: value(env, "SOUS_STACK_THROTTLED_TENANT"),
    admin_tenant: value(env, "SOUS_STACK_ADMIN_TENANT"),
  };

  let failed = 0;
  for (const scenario of scenarios) {
    const report = await runScenario(scenario, {
      clients,
      env: envValues,
      fixturesDir,
      ...(options.runToken === undefined ? {} : { runToken: options.runToken }),
    });
    if (report.passed) {
      options.write(`PASS ${report.name}`);
    } else {
      failed++;
      options.write(`FAIL ${report.name}: ${report.problems.join("; ")}`);
    }
  }
  return failed === 0 ? 0 : 1;
}

function value(env: Readonly<Record<string, string | undefined>>, name: string): string {
  return (env[name] ?? "").trim();
}

// A path the environment names; an empty value names none.
function pathFrom(env: Readonly<Record<string, string | undefined>>, name: string): string | undefined {
  const path = value(env, name);
  return path === "" ? undefined : path;
}
