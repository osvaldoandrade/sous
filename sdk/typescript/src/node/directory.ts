import { readFile } from "node:fs/promises";
import { join } from "node:path";
import type { SousClient } from "../client.js";
import type { DeployOptions, DeployResult, FunctionSource } from "../deploy.js";
import { SousError } from "../errors.js";
import { entryFile, manifestFile, parseManifest, runtimeOf } from "../manifest.js";

/**
 * Reads the files of the function in dir, as `cs fn draft upload` does:
 * manifest.json and the entry file of its runtime (function.js, function.py
 * or module.wasm).
 */
export async function readFunctionDirectory(dir: string): Promise<FunctionSource> {
  const manifestPath = join(dir, manifestFile);
  const manifestBytes = await readLocalFile(manifestPath, `no ${manifestFile} in ${dir}`);
  let runtime: string;
  try {
    runtime = runtimeOf(parseManifest(manifestBytes));
  } catch (error) {
    throw new SousError(`${manifestPath}: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
  const entry = entryFile(runtime);
  const code = await readLocalFile(join(dir, entry), `no ${entry} in ${dir}: a ${runtime} function keeps its code in ${entry}`);
  return { files: { [manifestFile]: manifestBytes, [entry]: code } };
}

/**
 * Deploys the function in dir: creates it when it is missing, uploads its
 * draft, publishes it with the limits its manifest sets, and points the
 * alias of options at the new version.
 */
export async function deploy(client: SousClient, dir: string, options: DeployOptions = {}): Promise<DeployResult> {
  return client.functions.deploy(await readFunctionDirectory(dir), options);
}

async function readLocalFile(path: string, missing: string): Promise<Uint8Array> {
  try {
    return await readFile(path);
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") {
      throw new SousError(missing, { cause: error });
    }
    throw error;
  }
}
