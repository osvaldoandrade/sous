// Writes src/generated/openapi.ts, the types of the v1 API, from the OpenAPI
// document of the repository. With --check it writes nothing and fails when
// the committed file is not what the document gives, so that the types never
// drift from the contract.
import { spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const require = createRequire(import.meta.url);
const cli = join(dirname(require.resolve("openapi-typescript/package.json")), "bin", "cli.js");

const args = [
  cli,
  join(root, "..", "..", "api", "openapi", "openapi.yaml"),
  "--output",
  join(root, "src", "generated", "openapi.ts"),
  // An object schema without properties, such as the capabilities of a
  // version, holds any field: Record<string, unknown>, not Record<string, never>.
  "--empty-objects-unknown",
];
if (process.argv.includes("--check")) {
  args.push("--check");
}

const run = spawnSync(process.execPath, args, { stdio: "inherit" });
if (run.status !== 0 && process.argv.includes("--check")) {
  console.error("src/generated/openapi.ts differs from api/openapi/openapi.yaml: run `npm run generate` and commit the result.");
}
process.exit(run.status ?? 1);
