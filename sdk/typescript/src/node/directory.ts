import { lstat, readFile, readlink, realpath } from "node:fs/promises";
import { basename, isAbsolute, join, resolve, sep } from "node:path";
import type { SousClient } from "../client.js";
import type { DeployOptions, DeployResult, FunctionSource } from "../deploy.js";
import { SousError } from "../errors.js";
import { entryFile, importPaths, manifestFile, manifestName, parseManifest, runtimeOf, type FunctionManifest } from "../manifest.js";

// The most symbolic links followed to reach a file of a function, as Linux
// follows 40 at most.
const maxLinks = 40;

/**
 * Reads the files of the function in dir: manifest.json, the entry file of
 * its runtime (function.js, function.py or module.wasm), and the files that
 * its imports name by path. None may be outside dir, nor be read through a
 * symbolic link that leads out of it or whose target is an absolute path.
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
 * Reads the file of the function in dir, so that the function of a
 * repository from somewhere else sends no file of this machine as its code.
 */
async function readInside(dir: string, file: string, missing: string): Promise<Uint8Array> {
  try {
    return await readFile(await resolveInside(dir, file));
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") {
      throw new SousError(missing, { cause: error });
    }
    throw error;
  }
}

/**
 * Where the file of the function in dir is, followed one name at a time from
 * dir, as the os.Root of the Go SDK follows it: a symbolic link, of the file
 * or of a directory on the way to it, whose target is an absolute path is
 * refused, wherever it leads, and so is one whose relative target leads out
 * of dir. A link whose relative target stays inside is followed. dir itself
 * may be reached through links.
 */
async function resolveInside(dir: string, file: string): Promise<string> {
  const root = await realpath(dir);
  // The names from root to where the walk is, none of them a link.
  const reached: string[] = [];
  const ahead = namesOf(file);
  let links = 0;
  for (let name = ahead.shift(); name !== undefined; name = ahead.shift()) {
    if (name === "" || name === ".") {
      continue;
    }
    if (name === "..") {
      if (reached.pop() === undefined) {
        throw new SousError(`${file} is outside ${dir}: it is read through a symbolic link that leads out of the directory`);
      }
      continue;
    }
    const path = join(root, ...reached, name);
    if (!(await lstat(path)).isSymbolicLink()) {
      reached.push(name);
      continue;
    }
    if (++links > maxLinks) {
      throw new SousError(`${file} is reached through more than ${maxLinks} symbolic links in ${dir}`);
    }
    const target = await readlink(path);
    if (isAbsolute(target)) {
      throw new SousError(
        `${file} is read through the symbolic link ${join(...reached, name)}, whose target is an absolute path, ${target}: a link of ${dir} must name its target by a relative path that stays inside the directory`,
      );
    }
    ahead.unshift(...namesOf(target));
  }
  return join(root, ...reached);
}

/** The names of a path, split at its separators. */
function namesOf(path: string): string[] {
  return path.split(sep === "\\" ? /[\\/]/ : "/");
}

/**
 * Deploys the function in dir: creates it when it is missing, uploads its
 * draft, and publishes it with the limits its manifest sets, signed when
 * options has a signer, and with the alias of options, which the publish
 * points at the new version.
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
