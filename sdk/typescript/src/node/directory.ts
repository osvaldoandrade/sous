import { readFile, realpath } from "node:fs/promises";
import { basename, isAbsolute, join, relative, resolve, sep } from "node:path";
import type { SousClient } from "../client.js";
import type { DeployOptions, DeployResult, FunctionSource } from "../deploy.js";
import { SousError } from "../errors.js";
import { entryFile, importPaths, manifestFile, manifestName, parseManifest, runtimeOf, type FunctionManifest } from "../manifest.js";

/**
 * Reads the files of the function in dir: manifest.json, the entry file of
 * its runtime (function.js, function.py or module.wasm), and the files that
 * its imports name by path. None may be outside dir, nor be read through a
 * symbolic link that leads out of it.
 */
export async function readFunctionDirectory(dir: string): Promise<FunctionSource> {
  const manifestPath = join(dir, manifestFile);
  const manifestBytes = await readInside(dir, manifestFile, `no ${manifestFile} in ${dir}`);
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
    [entry]: await readInside(dir, entry, `no ${entry} in ${dir}: a ${runtime} function keeps its code in ${entry}`),
  };
  for (const file of imported) {
    files[file] = await readInside(dir, file, `no ${file} in ${dir}, which an import of ${manifestFile} names`);
  }
  return { files };
}

/**
 * Reads the file of the function in dir, where the system resolves it. A
 * symbolic link, of the file or of a directory on the way to it, may lead
 * out of the directory: such a file is refused, so that the function of a
 * repository from somewhere else sends no file of this machine as its code.
 */
async function readInside(dir: string, file: string, missing: string): Promise<Uint8Array> {
  try {
    const resolved = await realpath(join(dir, file));
    const where = relative(await realpath(dir), resolved);
    if (where === ".." || where.startsWith(`..${sep}`) || isAbsolute(where)) {
      throw new SousError(`${file} is outside ${dir}: it is read through a symbolic link that leads out of the directory`);
    }
    return await readFile(resolved);
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") {
      throw new SousError(missing, { cause: error });
    }
    throw error;
  }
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
