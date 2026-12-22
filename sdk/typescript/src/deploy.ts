import { SousApiError, SousError } from "./errors.js";
import { entryFile, importPaths, manifestFile, parseManifest, runtimeOf, type FunctionManifest } from "./manifest.js";
import type { Alias, DraftUploaded, FunctionRecord, VersionConfig, VersionPublished } from "./models.js";
import type { RequestOptions } from "./options.js";
import type { AliasesService } from "./services/aliases.js";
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
  /** The name of the function. Default: the `name` of the manifest. */
  name?: string | undefined;
  /** The alias to point at the new version. Without one, no alias moves. */
  alias?: string | undefined;
  /**
   * The configuration of the version, such as `authz.invoke_http_roles`.
   * A limit it leaves out, or at 0, is the manifest's, when the manifest
   * sets it.
   */
  config?: VersionConfig | undefined;
  /** Signs the version, for an installation that requires signatures. */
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
  /** The alias, when the deploy set one. */
  alias: Alias | undefined;
}

interface Services {
  functions: FunctionsService;
  versions: VersionsService;
  aliases: AliasesService;
}

/**
 * The steps of `cs fn create`, `cs fn draft upload`, `cs fn publish` and
 * `cs fn alias set`, as the Deploy section of sdk/README.md lists them.
 */
export async function deployFunction(
  services: Services,
  target: { tenant: string; namespace: string },
  source: FunctionSource,
  options: DeployOptions,
): Promise<DeployResult> {
  const { signal } = options;
  const manifestContent = source.files[manifestFile];
  if (manifestContent === undefined) {
    throw new SousError(`the files of a function must hold ${manifestFile}`);
  }
  const manifest = parseManifest(manifestContent);
  const name = options.name ?? (typeof manifest.name === "string" ? manifest.name : undefined);
  if (name === undefined || name === "") {
    throw new TypeError(`a deploy needs the name of the function: pass name, or set it in ${manifestFile}`);
  }
  const runtime = runtimeOf(manifest);
  const entry = entryFile(runtime);
  for (const file of [entry, ...importPaths(manifest)]) {
    if (source.files[file] === undefined) {
      throw new SousError(`the files of the function must hold ${file}, which its manifest needs`);
    }
  }

  let record: FunctionRecord;
  let created = false;
  try {
    record = (await services.functions.get(name, { signal })).function;
  } catch (error) {
    if (!(error instanceof SousApiError && error.status === 404)) {
      throw error;
    }
    record = await services.functions.create({ name, runtime, entry, handler: "default" }, { signal });
    created = true;
  }

  const draft = await services.functions.uploadDraft(name, { files: source.files }, { signal });
  const config = publishConfig(manifest, options.config);
  const signature =
    options.sign === undefined
      ? undefined
      : await options.sign({ tenant: target.tenant, namespace: target.namespace, function: name, draft, config });
  const version = await services.versions.publish(
    name,
    Object.keys(config).length === 0 ? { draft_id: draft.draft_id } : { draft_id: draft.draft_id, config },
    { signal, signature },
  );
  const alias =
    options.alias === undefined ? undefined : await services.aliases.set(name, options.alias, version.version, { signal });
  return { function: record, created, draft, version, alias };
}

/**
 * The configuration of the publish: the one given, with each limit it
 * leaves out or at 0 taken from the manifest when the manifest sets it, and
 * left out otherwise, so that only the values that are set are sent.
 */
function publishConfig(manifest: FunctionManifest, given: VersionConfig | undefined): VersionConfig {
  const config: VersionConfig = { ...given };
  const limits = manifest.limits ?? {};
  const fill = (key: "timeout_ms" | "memory_mb" | "max_concurrency", fromManifest: unknown): void => {
    if (isSet(config[key])) {
      return;
    }
    if (isSet(fromManifest)) {
      config[key] = fromManifest;
    } else {
      delete config[key];
    }
  };
  fill("timeout_ms", limits.timeoutMs);
  fill("memory_mb", limits.memoryMb);
  fill("max_concurrency", limits.maxConcurrency);
  return config;
}

function isSet(limit: unknown): limit is number {
  return typeof limit === "number" && limit > 0;
}
