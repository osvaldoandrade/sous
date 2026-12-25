import { readFile, realpath } from "node:fs/promises";
import { basename, isAbsolute, join, relative, resolve } from "node:path";
import type { SousClient } from "../client.js";
import type { DeployOptions, DeployResult, FunctionSource } from "../deploy.js";
import { SousError } from "../errors.js";
import { entryFile, importPaths, manifestFile, manifestName, parseManifest, runtimeOf, type FunctionManifest } from "../manifest.js";

/**
 * Reads the files of the function in dir: manifest.json, the entry file of
 * its runtime (function.js, function.py or module.wasm), and the files that
 * its imports name by path. None may be outside dir.
 */
export async function readFunctionDirectory(dir: string): Promise<FunctionSource> {
  const manifestPath = join(dir, manifestFile);
  const manifestBytes = await readLocalFile(manifestPath, `no ${manifestFile} in ${dir}`);
  let manifest: FunctionManifest;
  let runtime: string;
  let imported: string[];
  try {
    manifest = parseManifest(manifestBytes);
    runtime = runtimeOf(manifest);
    imported = importPaths(manifest);
  } catch (error) {
    throw new SousError(`${manifestPath}: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
  const entry = entryFile(runtime);
  const files: Record<string, Uint8Array> = {
    [manifestFile]: manifestBytes,
    [entry]: await readLocalFile(join(dir, entry), `no ${entry} in ${dir}: a ${runtime} function keeps its code in ${entry}`),
  };
  const root = await realpath(dir);
  for (const file of imported) {
    const local = join(dir, file);
    const missing = `no ${file} in ${dir}, which an import of ${manifestFile} names`;
    const bytes = await readLocalFile(local, missing);
    // A symbolic link may lead out of the directory.
    const where = relative(root, await realpath(local));
    if (where.startsWith("..") || isAbsolute(where)) {
      throw new SousError(`${file}, which an import of ${manifestFile} names, is outside ${dir}`);
    }
    files[file] = bytes;
  }
  return { files };
}

/**
 * Deploys the function in dir: creates it when it is missing, uploads its
 * draft, publishes it with the limits its manifest sets, signed when
 * options has a signer, and points the alias of options at the new version.
 * The function is the one options names, or else the one the manifest names
 * in its `name`, or else the one of the base name of dir.
 */
export async function deploy(client: SousClient, dir: string, options: DeployOptions = {}): Promise<DeployResult> {
  const source = await readFunctionDirectory(dir);
  const name = options.name !== undefined && options.name !== "" ? options.name : nameIn(dir, source);
  return client.functions.deploy(source, { ...options, name });
}

/**
 * The name of the function in dir, for a deploy that is given none: the one
 * its manifest names, or else the base name of the directory. A directory
 * without one, the root, gives none.
 */
function nameIn(dir: string, source: FunctionSource): string | undefined {
  const manifest = source.files[manifestFile];
  const named = manifest === undefined ? undefined : manifestName(parseManifest(manifest));
  return named ?? (basename(resolve(dir)) || undefined);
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
