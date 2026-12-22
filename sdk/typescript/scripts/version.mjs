// Writes the version of package.json into src/version.ts. npm runs it after
// `npm version` changes package.json, so the User-Agent of a release names
// the release.
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const { version } = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
const file = join(root, "src", "version.ts");
const source = readFileSync(file, "utf8");
const updated = source.replace(/export const VERSION = ".*";/, `export const VERSION = ${JSON.stringify(version)};`);
if (updated === source && !source.includes(`export const VERSION = ${JSON.stringify(version)};`)) {
  console.error(`could not find the VERSION constant in ${file}`);
  process.exit(1);
}
writeFileSync(file, updated);
