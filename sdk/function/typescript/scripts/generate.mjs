// Writes index.d.ts, the declarations of the package, from
// internal/runtime/types/cs.d.ts, the declarations the cs-js runtime is held
// to and that `cs fn init` writes next to a function. With --check it writes
// nothing and fails when the committed file is not that one, so that the
// package never drifts from the runtime.
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const source = join(root, "..", "..", "..", "internal", "runtime", "types", "cs.d.ts");
const target = join(root, "index.d.ts");

const want = readFileSync(source);
if (process.argv.includes("--check")) {
  let got;
  try {
    got = readFileSync(target);
  } catch {
    got = Buffer.alloc(0);
  }
  if (!got.equals(want)) {
    console.error("index.d.ts differs from internal/runtime/types/cs.d.ts: run `npm run generate` and commit the result.");
    process.exit(1);
  }
} else {
  writeFileSync(target, want);
}
