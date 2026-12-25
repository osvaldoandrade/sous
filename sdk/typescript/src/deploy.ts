import { SousApiError, SousError } from "./errors.js";
import { deployKey } from "./idempotency.js";
import { isRecord } from "./json.js";
import { entryFile, importPaths, manifestFile, manifestName, parseManifest, runtimeOf, type FunctionManifest } from "./manifest.js";
import type { Alias, DraftUploaded, FunctionRecord, VersionConfig, VersionPublished } from "./models.js";
import type { RequestOptions } from "./options.js";
import type { FunctionsService } from "./services/functions.js";
import type { VersionsService } from "./services/versions.js";

/** The files of a function to deploy. */
export interface FunctionSource {
  /**
   * The files of the bundle by their paths in it, bytes or text in UTF-8:
   * manifest.json, the entry file of its runtime, and the files its imports
   * name by path.
   */
  files: Readonly<Record<string, Uint8Array | string>>;
}

/**
 * What the signature of a publish covers: see
 * wiki/Managing-Functions-Signing-and-SBOM.md, "The signed payload".
 */
export interface SignRequest {
  tenant: string;
  namespace: string;
  function: string;
  /** The draft the publish makes a version of: its sha256 is the bundle's. */
  draft: DraftUploaded;
  /** Exactly the configuration the publish sends, which the version is stored with. */
  config: VersionConfig;
}

/**
 * Signs a version: called after the upload with what the signature covers,
 * it returns the X-CS-Signature header, `<kid>:<signature>`.
 * `ed25519Signer` of `@osvaldoandrade/sous/node` makes one.
 */
export type DeploySigner = (request: SignRequest) => string | Promise<string>;

/** The options of a deploy. */
export interface DeployOptions extends RequestOptions {
  /**
   * The name of the function. Without one, or with an empty one, it is the
   * `name` of the manifest, and then, for `deploy` of
   * `@osvaldoandrade/sous/node`, which reads a directory, the base name of
   * the directory. `functions.deploy` is given files and no directory: it
   * needs the name here or in the manifest.
   */
  name?: string | undefined;
  /**
   * The alias to point at the new version. The publish names it, as in the
   * Go SDK, and the server moves it in the write of the version: a deploy
   * publishes and moves the alias, or does neither. Without one, or with an
   * empty one, no alias moves.
   */
  alias?: string | undefined;
  /**
   * The configuration of the version, such as `authz.invoke_http_roles`.
   * A limit it leaves out, or at 0, is the manifest's, and so are
   * capabilities it leaves out. The control plane refuses capabilities other
   * than the manifest's, which are the ones the runtimes apply: leave them
   * out.
   */
  config?: VersionConfig | undefined;
  /**
   * Signs the version, for an installation that requires signatures. A
   * function whose manifest declares imports cannot be signed by a deploy:
   * the publish adds them to the bundle, whose sha256 no client knows
   * before.
   */
  sign?: DeploySigner | undefined;
}

/** What a deploy did. */
export interface DeployResult {
  /** The function, as it was or as the deploy created it. */
  function: FunctionRecord;
  /** Whether the deploy created the function. */
  created: boolean;
  draft: DraftUploaded;
  version: VersionPublished;
  /**
   * The alias that the publish pointed at the version, when the options name
   * one: its name, the version, and the time of the publish, published_at_ms,
   * for its updated_at_ms, since the answer of a publish holds no alias.
   */
  alias: Alias | undefined;
}

interface Services {
  functions: FunctionsService;
  versions: VersionsService;
}

/**
 * The steps of `cs fn create`, `cs fn draft upload` and `cs fn publish`, as
 * the Deploy section of sdk/README.md lists them. The creation and the
 * publish carry Idempotency-Keys of their own, so that the client can repeat
 * them.
 */
export async function deployFunction(
  services: Services,
  target: { tenant: string; namespace: string },
  source: FunctionSource,
  options: DeployOptions,
): Promise<DeployResult> {
  // Each step carries the signal and the request id of the deploy.
  const { signal, requestId } = options;
  const manifestContent = source.files[manifestFile];
  if (manifestContent === undefined) {
    throw new SousError(`the files of a function must hold ${manifestFile}`);
  }
  const manifest = parseManifest(manifestContent);
  const name = options.name !== undefined && options.name !== "" ? options.name : manifestName(manifest);
  if (name === undefined) {
    throw new TypeError(`a deploy needs the name of the function: pass name, or set it in ${manifestFile}`);
  }
  const runtime = runtimeOf(manifest);
  const entry = entryFile(runtime);
  for (const file of [entry, ...importPaths(manifest)]) {
    if (source.files[file] === undefined) {
      throw new SousError(`the files of the function must hold ${file}, which its manifest needs`);
    }
  }
  if (options.sign !== undefined && isRecord(manifest.imports) && Object.keys(manifest.imports).length > 0) {
    throw new SousError(
      `${name} cannot be signed by a deploy: its manifest declares imports, which the publish adds to the bundle, so the sha256 the signature covers is not the draft's and is known only after the publish`,
    );
  }

  // Both before the first request, so that a runtime that cannot make them
  // stops the deploy before it sends anything.
  const createKey = await deployKey();
  const publishKey = await deployKey();

  let record: FunctionRecord;
  let created = false;
  try {
    record = (await services.functions.get(name, { signal, requestId })).function;
  } catch (error) {
    // A missing function is told by its code: a 404 with another, such as
    // that of a server without the route, says nothing of the function.
    if (!(error instanceof SousApiError && error.code === "CS_NOT_FOUND")) {
      throw error;
    }
    record = await services.functions.create({ name, runtime, entry, handler: "default" }, { signal, requestId, idempotencyKey: createKey });
    created = true;
  }
  // The record of a function keeps the runtime it was created with, and the
  // server does not hold a version to it: a manifest of another runtime
  // would publish versions that the record does not describe. A record
  // without a runtime is not held to one.
  const existing: unknown = record.runtime;
  if (!created && typeof existing === "string" && existing !== "" && existing !== runtime) {
    throw new SousError(`function ${name} runs on ${existing}, and its manifest names ${runtime}`);
  }

  const draft = await services.functions.uploadDraft(name, { files: source.files }, { signal, requestId });
  // The signature covers this configuration, which the publish sends whole.
  const config = deployConfig(manifest, options.config);
  const signature =
    options.sign === undefined
      ? undefined
      : await options.sign({ tenant: target.tenant, namespace: target.namespace, function: name, draft, config });
  // The publish moves the alias in the write of the version, so that no
  // setAlias that fails leaves the version published without it. A publish
  // repeated with the same draft answers the version it made, and the alias
  // does not move again.
  const aliasName = options.alias !== undefined && options.alias !== "" ? options.alias : undefined;
  const version = await services.versions.publish(
    name,
    { draft_id: draft.draft_id, config, ...(aliasName === undefined ? {} : { alias: aliasName }) },
    { signal, requestId, signature, idempotencyKey: publishKey },
  );
  const alias = aliasName === undefined ? undefined : { alias: aliasName, version: version.version, updated_at_ms: version.published_at_ms };
  return { function: record, created, draft, version, alias };
}

/**
 * The whole configuration a version is stored with, every field explicit:
 * the one given, with the defaults the control plane fills in from the
 * manifest (internal/app/publish, withManifestDefaults). A limit left out or
 * at 0 takes the manifest's, capabilities left out take the manifest's, in
 * the shape the control plane gives them, a list the manifest leaves out
 * null, invoke only when the manifest lists functions under it, and a
 * durability, logs or a sampling policy left out the manifest's, if it names
 * them: the durability and the logs as written.
 */
export function deployConfig(manifest: FunctionManifest, given: VersionConfig | undefined): VersionConfig {
  const limits = manifest.limits ?? {};
  const authz = given?.authz ?? {};
  return {
    ...given,
    timeout_ms: firstSet(given?.timeout_ms, limits.timeoutMs),
    memory_mb: firstSet(given?.memory_mb, limits.memoryMb),
    max_concurrency: firstSet(given?.max_concurrency, limits.maxConcurrency),
    env: given?.env ?? {},
    capabilities: given?.capabilities ?? manifestCapabilities(manifest),
    authz: {
      ...authz,
      invoke_http_roles: authz.invoke_http_roles ?? [],
      invoke_schedule_roles: authz.invoke_schedule_roles ?? [],
      invoke_cadence_roles: authz.invoke_cadence_roles ?? [],
    },
    secrets: given?.secrets ?? [],
    ...durabilityOf(manifest, given),
    ...samplingOf(manifest, given),
    ...logsOf(manifest, given),
  };
}

/** The sampling a deploy publishes: the one given, or else the manifest's. */
function samplingOf(manifest: FunctionManifest, given: VersionConfig | undefined): Pick<VersionConfig, "sampling"> {
  if (given?.sampling !== undefined) {
    return { sampling: given.sampling };
  }
  const named = manifest.sampling;
  if (!isRecord(named)) {
    return {};
  }
  const sampling: NonNullable<VersionConfig["sampling"]> = {};
  if (typeof named.mode === "string") {
    sampling.mode = named.mode;
  }
  if (typeof named.headPerMinute === "number") {
    sampling.head_per_minute = named.headPerMinute;
  }
  if (typeof named.tailOnError === "boolean") {
    sampling.tail_on_error = named.tailOnError;
  }
  if (typeof named.tailOnSlowMs === "number") {
    sampling.tail_on_slow_ms = named.tailOnSlowMs;
  }
  if (typeof named.probability === "number") {
    sampling.probability = named.probability;
  }
  return { sampling };
}

/**
 * The durability a deploy publishes: the one given, or else the manifest's,
 * as written, as the Go and Rust SDKs send it. The control plane judges it,
 * and refuses one it does not know with 400 CS_VALIDATION_FAILED. An empty
 * one is none.
 */
function durabilityOf(manifest: FunctionManifest, given: VersionConfig | undefined): Pick<VersionConfig, "durability"> {
  if (given?.durability !== undefined) {
    return { durability: given.durability };
  }
  const named = manifest.durability;
  return typeof named === "string" && named !== "" ? { durability: named as VersionConfig["durability"] } : {};
}

/** The logs a deploy publishes: the ones given, or else the manifest's, as written, as the durability is. */
function logsOf(manifest: FunctionManifest, given: VersionConfig | undefined): Pick<VersionConfig, "logs"> {
  if (given?.logs !== undefined) {
    return { logs: given.logs };
  }
  const named = manifest.logs;
  return typeof named === "string" && named !== "" ? { logs: named as VersionConfig["logs"] } : {};
}

function firstSet(given: number | undefined, fromManifest: unknown): number {
  if (given !== undefined && given !== 0) {
    return given;
  }
  return typeof fromManifest === "number" ? fromManifest : 0;
}

function manifestCapabilities(manifest: FunctionManifest): Record<string, unknown> {
  const declared = isRecord(manifest.capabilities) ? manifest.capabilities : {};
  const part = (value: unknown): Record<string, unknown> => (isRecord(value) ? value : {});
  const list = (value: unknown): unknown[] | null => (Array.isArray(value) ? value : null);
  const kv = part(declared["kv"]);
  const codeq = part(declared["codeq"]);
  const http = part(declared["http"]);
  const capabilities: Record<string, unknown> = {
    kv: { prefixes: list(kv["prefixes"]), ops: list(kv["ops"]) },
    codeq: { publish_topics: list(codeq["publishTopics"]) },
    http: { allow_hosts: list(http["allowHosts"]), timeout_ms: typeof http["timeoutMs"] === "number" ? http["timeoutMs"] : 0 },
  };
  // invoke is there only when the manifest lists functions under it, as the
  // control plane fills it in, so that a manifest without it keeps the
  // configuration, and the signature, it had.
  const functions = list(part(declared["invoke"])["functions"]);
  if (functions !== null && functions.length > 0) {
    capabilities["invoke"] = { functions };
  }
  // So is cadence, when the manifest lists domains under it.
  const domains = list(part(declared["cadence"])["domains"]);
  if (domains !== null && domains.length > 0) {
    capabilities["cadence"] = { domains };
  }
  return capabilities;
}
