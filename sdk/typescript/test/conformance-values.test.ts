import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile, mkdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { Json } from "../conformance/format.js";
import { checkList, matches, missing, valueAt } from "../conformance/match.js";
import { MissingVariableError, ValueError, evaluate, evaluateTemplate } from "../conformance/values.js";

const vars = new Map<string, Json>([
  ["run", "abc12345"],
  ["env.tenant", "acme"],
  ["max", 16],
  ["ratio", 0.5],
  ["on", true],
  ["info", { limits: { max: 16 } }],
  ["none", null],
]);

test("a template of one ${name} takes the value with its JSON type", () => {
  assert.equal(evaluateTemplate("${max}", vars), 16);
  assert.deepEqual(evaluateTemplate("${info}", vars), { limits: { max: 16 } });
  assert.equal(evaluateTemplate("${none}", vars), null);
  assert.equal(evaluateTemplate("${on}", vars), true);
});

test("in a longer template each ${name} is the text of its value", () => {
  assert.equal(evaluateTemplate("conf-${run}-${env.tenant}", vars), "conf-abc12345-acme");
  assert.equal(evaluateTemplate("${max} bytes, ${ratio} full, ${on}", vars), "16 bytes, 0.5 full, true");
  assert.equal(evaluateTemplate("no reference", vars), "no reference");
});

test("an object, an array or null cannot be part of a longer template", () => {
  assert.throws(() => evaluateTemplate("x${info}", vars), ValueError);
  assert.throws(() => evaluateTemplate("${none}!", vars), ValueError);
});

test("a variable without a value, and a ${ that is not closed, are errors", () => {
  assert.throws(() => evaluateTemplate("${later}", vars), (e: unknown) => e instanceof MissingVariableError && e.variable === "later");
  assert.throws(() => evaluateTemplate("a ${run", vars), ValueError);
});

test("every string of a value is a template; the keys and the matchers' keys stay", () => {
  assert.deepEqual(evaluate({ name: "${run}", n: ["${max}", 1], m: { $gte: "${max}", $not: "" } }, vars), {
    name: "abc12345",
    n: [16, 1],
    m: { $gte: 16, $not: "" },
  });
});

test("$base64_fill makes the base64 of n + m bytes of a", () => {
  const fixturesDir = "/nowhere";
  assert.equal(evaluate({ $base64_fill: { bytes: 3 } }, vars, { fixturesDir }), "YWFh");
  assert.equal(evaluate({ $base64_fill: { bytes: "${max}", plus: 1 } }, vars, { fixturesDir }), Buffer.alloc(17, "a").toString("base64"));
  assert.throws(() => evaluate({ $base64_fill: { bytes: -1 } }, vars, { fixturesDir }), ValueError);
  assert.throws(() => evaluate({ $base64_fill: { plus: 1 } }, vars, { fixturesDir }), ValueError);
  assert.throws(() => evaluate({ $base64_fill: { bytes: 1 }, other: 1 }, vars, { fixturesDir }), ValueError);
  assert.throws(() => evaluate({ $made_up: 1 }, vars, { fixturesDir }), ValueError);
});

test("$fixture_files reads manifest.json and the file its entry names, in base64", async (t) => {
  const fixturesDir = await mkdtemp(join(tmpdir(), "sous-fixtures-"));
  t.after(() => rm(fixturesDir, { recursive: true, force: true }));
  await mkdir(join(fixturesDir, "hello"));
  const manifest = '{"entry":"main.js","runtime":"cs-js"}';
  await writeFile(join(fixturesDir, "hello", "manifest.json"), manifest);
  await writeFile(join(fixturesDir, "hello", "main.js"), "export default () => 1;");
  await writeFile(join(fixturesDir, "hello", "README.md"), "not part of it");
  assert.deepEqual(evaluate({ files: { $fixture_files: "hello" } }, vars, { fixturesDir }), {
    files: {
      "manifest.json": Buffer.from(manifest).toString("base64"),
      "main.js": Buffer.from("export default () => 1;").toString("base64"),
    },
  });
  assert.throws(() => evaluate({ $fixture_files: "../hello" }, vars, { fixturesDir }), ValueError);
});

test("a result matches as a subset: the members it names, arrays item by item", () => {
  const result: Json = { name: "f", runtime: "cs-js", aliases: [{ alias: "live", version: 1 }], n: 1 };
  assert.ok(matches(result, { name: "f" }));
  assert.ok(matches(result, { aliases: [{ alias: "live" }], n: 1.0 }));
  assert.ok(!matches(result, { aliases: [] }), "an array has the length it lists");
  assert.ok(!matches(result, { name: "g" }));
  assert.ok(!matches(result, { n: "1" }), "a number is not a string");
  assert.ok(!matches([1], { name: "f" }), "an object is not an array");
  assert.ok(matches(result, {}), "an empty object names no member");
});

test("a member the result does not have matches only an empty value", () => {
  for (const empty of [null, "", 0, false, [], {}]) {
    assert.ok(matches({}, { gone: empty }), JSON.stringify(empty));
  }
  for (const value of ["x", 1, true, [1], { a: 1 }]) {
    assert.ok(!matches({}, { gone: value }), JSON.stringify(value));
  }
});

test("the matchers, alone and together", () => {
  assert.ok(matches(3, { $type: "integer" }));
  assert.ok(matches(3, { $type: "number" }));
  assert.ok(!matches(3.5, { $type: "integer" }));
  assert.ok(matches(missing, { $type: "null" }));
  assert.ok(matches({ a: [] }, { a: { $type: "array" }, b: { $type: "null" } }));
  assert.ok(matches("drf_123", { $type: "string", $contains: "drf_" }));
  assert.ok(matches(["cs:function:read"], { $contains: "cs:function:read", $not: { $contains: "cs:function:create" } }));
  assert.ok(matches([{ name: "a" }, { name: "b" }], { $contains: { name: "b" }, $len: 2 }));
  assert.ok(!matches(missing, { $contains: "x" }), "$contains does not match a missing member");
  assert.ok(!matches(missing, { $len: 0 }));
  assert.ok(!matches(missing, { $gte: 0 }));
  assert.ok(matches(missing, { $not: "x" }));
  assert.ok(matches(5, { $gte: 5, $lte: 5 }));
  assert.ok(!matches(5, { $gte: 6 }));
  assert.ok(matches({ cursor: "c1" }, { cursor: { $type: "string", $not: "" } }));
  assert.ok(!matches({ cursor: "" }, { cursor: { $type: "string", $not: "" } }));
  assert.throws(() => matches(1, { $between: [0, 2] }), ValueError);
  assert.throws(() => matches(1, { $type: "float" }), ValueError);
});

test("a list check reads an array, or the items of a page", () => {
  const page: Json = { items: [{ name: "a" }, { name: "b" }], next_cursor: "" };
  assert.equal(checkList(page, { count: 2, min_count: 1, contains: [{ name: "b" }], excludes: [{ name: "c" }] }), undefined);
  assert.equal(checkList([1, 2, 3], { min_count: 3 }), undefined);
  assert.match(checkList(page, { count: 3 }) ?? "", /2 items, not 3/);
  assert.match(checkList(page, { contains: [{ name: "z" }] }) ?? "", /no item matches/);
  assert.match(checkList(page, { excludes: [{ name: "a" }] }) ?? "", /must not have/);
  assert.match(checkList({ name: "a" }, { count: 1 }) ?? "", /not a list/);
});

test("a save path names members and indexes, or . for the whole result", () => {
  const result: Json = { items: [{ name: "a" }], limits: { max_bundle_bytes: 16 } };
  assert.equal(valueAt(result, "items.0.name"), "a");
  assert.equal(valueAt(result, "limits.max_bundle_bytes"), 16);
  assert.deepEqual(valueAt(result, "."), result);
  assert.throws(() => valueAt(result, "items.1.name"), ValueError);
  assert.throws(() => valueAt(result, "nothing"), ValueError);
});
