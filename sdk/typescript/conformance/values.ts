// The values of a scenario: templates, which name variables with ${name},
// and the generators of arguments. sdk/conformance/README.md, "Values".
import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { Json, JsonObject } from "./format.js";

/** The variables of a run of a scenario: run, env.*, the vars and what steps saved. */
export type Variables = ReadonlyMap<string, Json>;

/** A template that names a variable that has no value. */
export class MissingVariableError extends Error {
  override name = "MissingVariableError";
  readonly variable: string;

  constructor(variable: string) {
    super(`\${${variable}} has no value`);
    this.variable = variable;
  }
}

/** A value that the format does not allow, found while evaluating it. */
export class ValueError extends Error {
  override name = "ValueError";
}

const reference = /\$\{([^}]*)\}/g;
const wholeReference = /^\$\{([^}]*)\}$/;

/**
 * Evaluates a template. One that is one ${name} and nothing else takes the
 * value of the variable with its JSON type; in any other, each ${name} is
 * replaced by the text of the value.
 */
export function evaluateTemplate(template: string, vars: Variables): Json {
  const whole = wholeReference.exec(template);
  if (whole !== null) {
    return lookup(whole[1] ?? "", vars);
  }
  if (template.replace(reference, "").includes("${")) {
    throw new ValueError(`${JSON.stringify(template)}: a \${ is not closed`);
  }
  return template.replace(reference, (_match, name: string) => textOf(name, lookup(name, vars)));
}

/** Evaluates a template that must give a string, such as a tenant or a namespace. */
export function evaluateString(template: string, vars: Variables, where: string): string {
  const value = evaluateTemplate(template, vars);
  if (typeof value !== "string") {
    throw new ValueError(`${where} is ${JSON.stringify(value)}, not a string`);
  }
  return value;
}

/** What makes the generators of arguments. */
export interface GeneratorContext {
  /** The directory of the fixtures of the suite, sdk/conformance/fixtures. */
  readonly fixturesDir: string;
}

/**
 * Evaluates every string of a value as a template. With generators, an
 * object with a key that starts with $ is a generator, replaced by what it
 * makes; without, such an object is a matcher of an expectation, whose
 * operands are evaluated and whose keys stay.
 */
export function evaluate(value: Json, vars: Variables, generators?: GeneratorContext): Json {
  if (typeof value === "string") {
    return evaluateTemplate(value, vars);
  }
  if (Array.isArray(value)) {
    return value.map((item) => evaluate(item, vars, generators));
  }
  if (value === null || typeof value !== "object") {
    return value;
  }
  if (generators !== undefined && isSpecial(value)) {
    return generate(value, vars, generators);
  }
  const out: JsonObject = {};
  for (const [key, member] of Object.entries(value)) {
    out[key] = evaluate(member, vars, generators);
  }
  return out;
}

/** Whether an object is a matcher or a generator: one with a key that starts with $. */
export function isSpecial(value: JsonObject): boolean {
  return Object.keys(value).some((key) => key.startsWith("$"));
}

function generate(generator: JsonObject, vars: Variables, context: GeneratorContext): Json {
  const keys = Object.keys(generator);
  if (keys.length !== 1) {
    throw new ValueError(`a generator is an object with one $ key, not ${keys.join(", ")}`);
  }
  const key = keys[0] ?? "";
  const operand = generator[key] ?? null;
  switch (key) {
    case "$base64_fill":
      return base64Fill(operand, vars);
    case "$fixture_files":
      return fixtureFiles(operand, vars, context);
    default:
      throw new ValueError(`${key} is not a generator`);
  }
}

// {"$base64_fill": {"bytes": n, "plus": m}}: the base64 of n + m bytes "a".
function base64Fill(operand: Json, vars: Variables): Json {
  if (operand === null || typeof operand !== "object" || Array.isArray(operand)) {
    throw new ValueError("$base64_fill takes {bytes, plus}");
  }
  for (const key of Object.keys(operand)) {
    if (key !== "bytes" && key !== "plus") {
      throw new ValueError(`$base64_fill has no member ${key}`);
    }
  }
  if (operand["bytes"] === undefined) {
    throw new ValueError("$base64_fill needs bytes");
  }
  const bytes = count(evaluate(operand["bytes"], vars), "$base64_fill.bytes");
  const plus = operand["plus"] === undefined ? 0 : count(evaluate(operand["plus"], vars), "$base64_fill.plus");
  return Buffer.alloc(bytes + plus, "a").toString("base64");
}

// {"$fixture_files": "<fixture>"}: manifest.json of the fixture and the file
// its entry names, each in base64, by its name.
function fixtureFiles(operand: Json, vars: Variables, context: GeneratorContext): Json {
  const name = typeof operand === "string" ? evaluateTemplate(operand, vars) : operand;
  if (typeof name !== "string" || name === "" || name.includes("/") || name.startsWith(".")) {
    throw new ValueError(`$fixture_files names no fixture: ${JSON.stringify(operand)}`);
  }
  const dir = join(context.fixturesDir, name);
  const manifest = readFileSync(join(dir, "manifest.json"));
  const parsed = JSON.parse(manifest.toString("utf8")) as { entry?: unknown };
  if (typeof parsed.entry !== "string" || parsed.entry === "") {
    throw new ValueError(`the manifest of the fixture ${name} names no entry`);
  }
  return {
    "manifest.json": manifest.toString("base64"),
    [parsed.entry]: readFileSync(join(dir, parsed.entry)).toString("base64"),
  };
}

function lookup(name: string, vars: Variables): Json {
  const value = vars.get(name);
  if (value === undefined) {
    throw new MissingVariableError(name);
  }
  return value;
}

// The text of a value in a longer template.
function textOf(name: string, value: Json): string {
  switch (typeof value) {
    case "string":
      return value;
    case "number":
    case "boolean":
      return String(value);
    default:
      throw new ValueError(`\${${name}} holds ${JSON.stringify(value)}, which cannot be part of a longer template`);
  }
}

function count(value: Json, where: string): number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0) {
    throw new ValueError(`${where} is ${JSON.stringify(value)}, not a whole number of 0 or more`);
  }
  return value;
}
