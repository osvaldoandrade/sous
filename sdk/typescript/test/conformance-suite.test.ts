// The runner knows every method of the suite as sdk/conformance/README.md
// lists it, and every scenario of scenarios.json is one it can run.
import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { parseSuite } from "../conformance/format.js";
import { methods } from "../conformance/methods.js";

const suiteDir = fileURLToPath(new URL("../../../conformance/", import.meta.url));

// The rows of the table of methods: method, arguments, query, result.
function specMethods(): Map<string, { args: string[]; query: string[] }> {
  const readme = readFileSync(`${suiteDir}README.md`, "utf8");
  const start = readme.indexOf("## Methods");
  const section = readme.slice(start, readme.indexOf("\n## ", start + 1));
  const table = new Map<string, { args: string[]; query: string[] }>();
  for (const line of section.split("\n")) {
    const cells = line.split("|").slice(1, -1).map((cell) => cell.trim());
    const name = /^`([a-zA-Z]+\.[a-zA-Z]+)`$/.exec(cells[0] ?? "")?.[1];
    if (cells.length !== 4 || name === undefined) {
      continue;
    }
    const tokens = (cell: string): string[] => [...cell.matchAll(/`([^`]+)`/g)].map((m) => m[1] ?? "");
    table.set(name, { args: tokens(cells[1] ?? ""), query: tokens(cells[2] ?? "") });
  }
  return table;
}

test("every method of the table of sdk/conformance/README.md has a call, with its arguments and query", () => {
  const spec = specMethods();
  assert.ok(spec.size >= 61, `read only ${spec.size} methods from the table`);
  const missing = [...spec.keys()].filter((name) => methods[name] === undefined);
  assert.deepEqual(missing, [], "methods of the table the runner cannot call");
  const extra = Object.keys(methods).filter((name) => !spec.has(name));
  assert.deepEqual(extra, [], "methods the table does not have");
  for (const [name, want] of spec) {
    assert.deepEqual(methods[name]?.args, want.args, `the arguments of ${name}`);
    assert.deepEqual(methods[name]?.query, want.query, `the query of ${name}`);
  }
});

test("every step of scenarios.json calls a method of the runner with its arguments", () => {
  const suite = parseSuite(readFileSync(`${suiteDir}scenarios.json`, "utf8"));
  assert.ok(suite.scenarios.length > 0);
  const problems: string[] = [];
  for (const scenario of suite.scenarios) {
    for (const step of [...scenario.steps, ...(scenario.cleanup ?? [])]) {
      const where = `${scenario.name}, ${step.call}`;
      const method = methods[step.call];
      if (method === undefined) {
        problems.push(`${where}: no such method`);
        continue;
      }
      const args = step.args ?? {};
      for (const declared of method.args.filter((a) => !a.endsWith("?"))) {
        if (args[declared] === undefined) {
          problems.push(`${where}: no ${declared}`);
        }
      }
      for (const name of Object.keys(args)) {
        if (!method.args.includes(name) && !method.args.includes(`${name}?`)) {
          problems.push(`${where}: ${name} is not an argument`);
        }
      }
      const fixture = args["fixture"];
      if (typeof fixture === "string" && !existsSync(`${suiteDir}fixtures/${fixture}/manifest.json`)) {
        problems.push(`${where}: no fixture ${fixture}`);
      }
    }
  }
  assert.deepEqual(problems, []);
});

test("the runner refuses a suite of another format, or with a member the format does not have", () => {
  assert.throws(() => parseSuite('{"format":"sous-conformance/v2","scenarios":[]}'), /sous-conformance\/v1/);
  const step = { call: "health.live", retries: 3 };
  assert.throws(
    () => parseSuite(JSON.stringify({ format: "sous-conformance/v1", scenarios: [{ name: "a", description: "d", steps: [step] }] })),
    /member retries/,
  );
  assert.throws(
    () => parseSuite(JSON.stringify({ format: "sous-conformance/v1", scenarios: [{ name: "a", description: "d", steps: [{ call: "x", as: "root" }] }] })),
    /as "root"/,
  );
});
