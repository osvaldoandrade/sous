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
  /** The Cadence domains of the tenant whose workflows the function may
   * start and talk to, with cs.cadence.startWorkflow and the calls beside it. */
  cadence?: { domains?: string[] | null };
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
   * configuration names none publishes this one, as written: the control
   * plane refuses another value.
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
   * configuration names none publishes this one, as written: the control
   * plane refuses another value.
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

/**
 * Reads manifest.json. A member that a deploy reads must be of its type, or
 * null, which is as if it were absent: a string for the name, the runtime,
 * the durability and the logs, and for the limits, the capabilities, the
 * imports and the sampling the objects that FunctionManifest describes. A
 * member of another type is an error, as in the Go and Rust SDKs.
 */
export function parseManifest(content: Uint8Array | string): FunctionManifest {
  const text = typeof content === "string" ? content : new TextDecoder().decode(content);
  const value = parseJson(text);
  if (!isRecord(value)) {
    throw new SousError(`${manifestFile} is not a JSON object`);
  }
  checkMembers(value, deployedMembers, "");
  return value as FunctionManifest;
}

/**
 * Checks the type of a member of the manifest, which where names, such as
 * limits.timeoutMs: it throws when the member is of another one.
 */
type MemberType = (value: unknown, where: string) => void;

function memberType(test: (value: unknown) => boolean, what: string): MemberType {
  return (value, where) => {
    if (!test(value)) {
      throw new SousError(`the ${where} of ${manifestFile} is not ${what}`);
    }
  };
}

const text = memberType((value) => typeof value === "string", "a string");
// A whole number that a number of JavaScript holds exactly, as the Go and
// Rust SDKs read these members into integers.
const whole = memberType((value) => Number.isSafeInteger(value), "a whole number");
const number = memberType((value) => typeof value === "number", "a number");
const flag = memberType((value) => typeof value === "boolean", "true or false");
const texts = memberType((value) => Array.isArray(value) && value.every((item) => typeof item === "string"), "a list of strings");
const anObject = memberType(isRecord, "an object");

/** An object whose members are of their types, when they are there and not null. */
function object(members: Readonly<Record<string, MemberType>>): MemberType {
  return (value, where) => {
    anObject(value, where);
    checkMembers(value as Record<string, unknown>, members, where);
  };
}

/** An object whose every member that is not null is of one type, such as the imports by their names. */
function objectOf(type: MemberType): MemberType {
  return (value, where) => {
    anObject(value, where);
    for (const [name, member] of Object.entries(value as Record<string, unknown>)) {
      if (member !== null) {
        type(member, `${where}[${JSON.stringify(name)}]`);
      }
    }
  };
}

function checkMembers(value: Record<string, unknown>, members: Readonly<Record<string, MemberType>>, where: string): void {
  for (const [name, type] of Object.entries(members)) {
    const member = value[name];
    if (member !== undefined && member !== null) {
      type(member, where === "" ? name : `${where}.${name}`);
    }
  }
}

// The members of the manifest that a deploy reads, as the Go SDK reads them.
const deployedMembers: Readonly<Record<string, MemberType>> = {
  name: text,
  runtime: text,
  durability: text,
  logs: text,
  limits: object({ timeoutMs: whole, memoryMb: whole, maxConcurrency: whole }),
  capabilities: object({
    kv: object({ prefixes: texts, ops: texts }),
    codeq: object({ publishTopics: texts }),
    http: object({ allowHosts: texts, timeoutMs: whole }),
    invoke: object({ functions: texts }),
    cadence: object({ domains: texts }),
  }),
  imports: objectOf(object({ path: text })),
  sampling: object({ mode: text, headPerMinute: whole, tailOnError: flag, tailOnSlowMs: whole, probability: number }),
};
