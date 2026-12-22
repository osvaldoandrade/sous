// How a result meets an expectation: matching as a subset, matchers, list
// checks and the paths of save. sdk/conformance/README.md, "Expectations".
import type { Json, JsonObject, ListExpectation } from "./format.js";
import { ValueError, isSpecial } from "./values.js";

/** A member that the result does not have. */
export const missing: unique symbol = Symbol("missing");
export type Actual = Json | typeof missing;

const matchTypes = ["string", "number", "integer", "boolean", "object", "array", "null"];

/**
 * Whether actual matches expected as a subset: an object names the members
 * it checks, an array has the length and items it lists, any other value is
 * equal, and an object with $ keys is a matcher. A member the result does not
 * have matches only null, "", 0, false, [] and {}.
 */
export function matches(actual: Actual, expected: Json): boolean {
  if (actual === missing) {
    return matchesMissing(expected);
  }
  if (Array.isArray(expected)) {
    return Array.isArray(actual) && actual.length === expected.length && expected.every((item, i) => matches(actual[i] ?? null, item));
  }
  if (expected !== null && typeof expected === "object") {
    if (isSpecial(expected)) {
      return matcher(actual, expected);
    }
    if (!isObject(actual)) {
      return false;
    }
    return Object.entries(expected).every(([key, member]) => matches(Object.hasOwn(actual, key) ? (actual[key] ?? null) : missing, member));
  }
  return actual === expected;
}

function matchesMissing(expected: Json): boolean {
  if (expected === null || expected === "" || expected === 0 || expected === false) {
    return true;
  }
  if (Array.isArray(expected)) {
    return expected.length === 0;
  }
  if (typeof expected === "object") {
    return isSpecial(expected) ? matcher(missing, expected) : Object.keys(expected).length === 0;
  }
  return false;
}

// Every member of a matcher must match.
function matcher(actual: Actual, m: JsonObject): boolean {
  return Object.entries(m).every(([key, operand]) => {
    switch (key) {
      case "$type":
        if (typeof operand !== "string" || !matchTypes.includes(operand)) {
          throw new ValueError(`$type ${JSON.stringify(operand)} is not one of ${matchTypes.join(", ")}`);
        }
        return typeOf(actual) === operand || (operand === "number" && typeOf(actual) === "integer");
      case "$contains":
        if (actual === missing) {
          return false;
        }
        if (typeof actual === "string") {
          return typeof operand === "string" && actual.includes(operand);
        }
        return Array.isArray(actual) && actual.some((item) => matches(item, operand));
      case "$not":
        return !matches(actual, operand);
      case "$len":
        return Array.isArray(actual) && actual.length === number(operand, key);
      case "$gte":
        return typeof actual === "number" && actual >= number(operand, key);
      case "$lte":
        return typeof actual === "number" && actual <= number(operand, key);
      default:
        throw new ValueError(`${key} is not a matcher${key.startsWith("$") ? "" : ": a matcher holds $ keys only"}`);
    }
  });
}

// The type of a value, as $type names it; a missing member is null. A whole
// number is an integer.
function typeOf(value: Actual): string {
  if (value === missing || value === null) {
    return "null";
  }
  if (Array.isArray(value)) {
    return "array";
  }
  if (typeof value === "number") {
    return Number.isInteger(value) ? "integer" : "number";
  }
  return typeof value;
}

function number(operand: Json, key: string): number {
  if (typeof operand !== "number") {
    throw new ValueError(`${key} takes a number, not ${JSON.stringify(operand)}`);
  }
  return operand;
}

/**
 * Checks the items of a list: the result when it is an array, its items when
 * it is a page. Returns what is wrong, or undefined.
 */
export function checkList(result: Json, list: ListExpectation): string | undefined {
  const items = Array.isArray(result) ? result : isObject(result) && Array.isArray(result["items"]) ? result["items"] : undefined;
  if (items === undefined) {
    return "the result is not a list";
  }
  if (list.count !== undefined && items.length !== list.count) {
    return `the list has ${items.length} items, not ${list.count}`;
  }
  if (list.min_count !== undefined && items.length < list.min_count) {
    return `the list has ${items.length} items, fewer than ${list.min_count}`;
  }
  for (const wanted of list.contains ?? []) {
    if (!items.some((item) => matches(item, wanted))) {
      return `no item matches ${JSON.stringify(wanted)}`;
    }
  }
  for (const unwanted of list.excludes ?? []) {
    if (items.some((item) => matches(item, unwanted))) {
      return `an item matches ${JSON.stringify(unwanted)}, which the list must not have`;
    }
  }
  return undefined;
}

/**
 * The value at a path into a result: names of members and indexes of arrays
 * separated by dots, or "." for the whole result. Throws when it leads
 * nowhere.
 */
export function valueAt(result: Json, path: string): Json {
  if (path === ".") {
    return result;
  }
  let at: Json = result;
  for (const part of path.split(".")) {
    if (Array.isArray(at) && /^\d+$/.test(part) && Number(part) < at.length) {
      at = at[Number(part)] ?? null;
    } else if (isObject(at) && Object.hasOwn(at, part)) {
      at = at[part] ?? null;
    } else {
      throw new ValueError(`the path ${path} leads nowhere in the result`);
    }
  }
  return at;
}

function isObject(value: Actual): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
