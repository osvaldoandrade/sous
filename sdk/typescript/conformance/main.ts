// npm run conformance: runs sdk/conformance/scenarios.json with this SDK.
// SOUS_CONFORMANCE_SUITE and SOUS_CONFORMANCE_FIXTURES may name the suite and
// its fixtures; without them, the runner finds those of the repository from
// where the tests compile this file, dist-test/conformance/main.js, two
// levels below the package.
import { fileURLToPath } from "node:url";
import { runConformance } from "./cli.js";

const suite = new URL("../../../conformance/", import.meta.url);

process.exitCode = await runConformance({
  env: process.env,
  suitePath: fileURLToPath(new URL("scenarios.json", suite)),
  fixturesDir: fileURLToPath(new URL("fixtures", suite)),
  write: (line) => process.stdout.write(`${line}\n`),
  warn: (line) => process.stderr.write(`${line}\n`),
});
