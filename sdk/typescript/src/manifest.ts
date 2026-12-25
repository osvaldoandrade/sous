import { SousError } from "./errors.js";
import { isRecord, parseJson } from "./json.js";

/** The file that describes a function in its bundle. */
export const manifestFile = "manifest.json";

/** The limits a manifest declares. The control plane takes those a publish leaves out. */
export interface ManifestLimits {
  timeoutMs?: number;
  memoryMb?: number;
  maxConcurrency?: number;
}

/**
 * The side effects a manifest declares. A publish whose configuration leaves
 * out capabilities takes these.
 */
export interface ManifestCapabilities {
  kv?: { prefixes?: string[] | null; ops?: string[] | null };
  codeq?: { publishTopics?: string[] | null };
  http?: { allowHosts?: string[] | null; timeoutMs?: number };
  /** The functions of the tenant the function may call with cs.invoke: a
   * function of its own namespace, or namespace/function. */
  invoke?: { functions?: string[] | null };
}

/** The sampling policy a manifest declares, in the camelCase of the manifest. */
export interface ManifestSampling {
  /** always (the default), head, tail or probabilistic. */
  mode?: string;
  headPerMinute?: number;
  tailOnError?: boolean;
  tailOnSlowMs?: number;
  probability?: number;
}

/** A dependency of the function: a URL the control plane fetches, or a file of the bundle. */
export interface ManifestImport {
  url?: string;
  /** A file of the function's directory, by its clean relative path. */
  path?: string;
  integrity?: string;
}

/** What a deploy reads of manifest.json; the control plane reads the rest at publish. */
export interface FunctionManifest {
  /**
   * The name of the function, which `cs fn init` writes. The control plane
   * does not read it; a deploy that is given no name takes it.
   */
  name?: string;
  schema?: string;
  /** cs-js (the default), cs-python or cs-wasm. */
  runtime?: string;
  entry?: string;
  handler?: string;
  limits?: ManifestLimits;
  capabilities?: ManifestCapabilities;
  imports?: Record<string, ManifestImport>;
  /**
   * When the activation of a call whose caller waits is written: sync (the
   * default) before the call is answered, async after. A deploy whose
   * configuration names none publishes this one.
   */
  durability?: string;
  /**
   * Which activations of the function are kept in full when their trigger
   * carries no policy of its own. A deploy whose configuration names none
   * publishes this one, as a policy of the configuration.
   */
  sampling?: ManifestSampling;
  /**
   * When the lines the function logs are written: end (the default) with the
   * final state of the activation, live also while it runs. A deploy whose
   * configuration names none publishes this one.
   */
  logs?: string;
  [field: string]: unknown;
}

// The file each runtime runs, as `cs fn create` and `cs fn draft upload` know them.
const entryFiles: Readonly<Record<string, string>> = {
  "cs-js": "function.js",
  "cs-python": "function.py",
  "cs-wasm": "module.wasm",
};

/**
 * The name a manifest gives its function: its `name`, unless it has none or
 * one that is blank.
 */
export function manifestName(manifest: FunctionManifest): string | undefined {
  const name: unknown = manifest.name;
  if (name === undefined || name === null) {
    return undefined;
  }
  if (typeof name !== "string") {
    throw new SousError(`the name of ${manifestFile} is not a string`);
  }
  return name.trim() === "" ? undefined : name;
}

/** The runtime of a manifest: the one it names, or cs-js. */
export function runtimeOf(manifest: FunctionManifest): string {
  return typeof manifest.runtime === "string" && manifest.runtime !== "" ? manifest.runtime : "cs-js";
}

/** The file a bundle of the runtime must have: function.js, function.py or module.wasm. */
export function entryFile(runtime: string): string {
  const file = entryFiles[runtime];
  if (file === undefined) {
    throw new SousError(`the manifest names an unknown runtime ${JSON.stringify(runtime)}: use one of ${Object.keys(entryFiles).join(", ")}`);
  }
  return file;
}

/**
 * The files that the imports of the manifest name by path, sorted, once
 * each. A blank path names none. A path must be one the control plane takes
 * a file of a bundle under, since it reads the import by its path as the
 * manifest writes it: `lib/zod.js`, not `./lib/zod.js` or
 * `../shared/zod.js`.
 */
export function importPaths(manifest: FunctionManifest): string[] {
  const paths = new Set<string>();
  const imports = manifest.imports;
  if (typeof imports !== "object" || imports === null) {
    return [];
  }
  for (const [spec, declared] of Object.entries(imports)) {
    const file = typeof declared === "object" && declared !== null ? declared.path : undefined;
    if (typeof file !== "string" || file.trim() === "") {
      continue;
    }
    if (!isCleanRelativePath(file)) {
      throw new SousError(
        `the import ${JSON.stringify(spec)} names ${JSON.stringify(file)}, which is not a clean relative path inside the function directory: the server refuses such a file name`,
      );
    }
    paths.add(file);
  }
  return [...paths].sort();
}

/**
 * Whether the control plane takes a file of a bundle under the name: not
 * absolute, without a backslash, and without a segment that is empty, `.`
 * or `..`.
 */
function isCleanRelativePath(file: string): boolean {
  if (file.startsWith("/") || file.includes("\\")) {
    return false;
  }
  return file.split("/").every((part) => part !== "" && part !== "." && part !== "..");
}

/** Reads manifest.json. */
export function parseManifest(content: Uint8Array | string): FunctionManifest {
  const text = typeof content === "string" ? content : new TextDecoder().decode(content);
  const value = parseJson(text);
  if (!isRecord(value)) {
    throw new SousError(`${manifestFile} is not a JSON object`);
  }
  return value as FunctionManifest;
}
