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

/** What a deploy reads of manifest.json; the control plane reads the rest at publish. */
export interface FunctionManifest {
  /** The name of the function, which `cs fn init` writes. */
  name?: string;
  schema?: string;
  /** cs-js (the default), cs-python or cs-wasm. */
  runtime?: string;
  entry?: string;
  handler?: string;
  limits?: ManifestLimits;
  [field: string]: unknown;
}

// The file each runtime runs, as `cs fn create` and `cs fn draft upload` know them.
const entryFiles: Readonly<Record<string, string>> = {
  "cs-js": "function.js",
  "cs-python": "function.py",
  "cs-wasm": "module.wasm",
};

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

/** Reads manifest.json. */
export function parseManifest(content: Uint8Array | string): FunctionManifest {
  const text = typeof content === "string" ? content : new TextDecoder().decode(content);
  const value = parseJson(text);
  if (!isRecord(value)) {
    throw new SousError(`${manifestFile} is not a JSON object`);
  }
  return value as FunctionManifest;
}
