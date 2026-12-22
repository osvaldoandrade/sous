import { SousApiError, SousError } from "./errors.js";
import { entryFile, manifestFile, parseManifest, runtimeOf, type FunctionManifest } from "./manifest.js";
import type { Alias, DraftUploaded, FunctionRecord, VersionConfig, VersionPublished } from "./models.js";
import type { RequestOptions } from "./options.js";
import type { AliasesService } from "./services/aliases.js";
import type { FunctionsService } from "./services/functions.js";
import type { VersionsService } from "./services/versions.js";

/** The files of a function to deploy. */
export interface FunctionSource {
  /** The files of the bundle by their paths in it, manifest.json among them: bytes, or text in UTF-8. */
  files: Readonly<Record<string, Uint8Array | string>>;
}

/** The options of a deploy. */
export interface DeployOptions extends RequestOptions {
  /** The name of the function. Default: the `name` of the manifest. */
  name?: string | undefined;
  /** The alias to point at the new version. Without one, no alias moves. */
  alias?: string | undefined;
  /**
   * The configuration of the version, such as `authz.invoke_http_roles`.
   * A limit it leaves out is the manifest's, when the manifest sets it.
   */
  config?: VersionConfig | undefined;
  /** The X-CS-Signature of the publish, `<kid>:<signature>`. */
  signature?: string | undefined;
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

/** The steps of `cs fn create`, `cs fn draft upload`, `cs fn publish` and `cs fn alias set`. */
export async function deployFunction(services: Services, source: FunctionSource, options: DeployOptions): Promise<DeployResult> {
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
  const version = await services.versions.publish(
    name,
    config === undefined ? { draft_id: draft.draft_id } : { draft_id: draft.draft_id, config },
    { signal, signature: options.signature },
  );
  const alias =
    options.alias === undefined ? undefined : await services.aliases.set(name, options.alias, version.version, { signal });
  return { function: record, created, draft, version, alias };
}

/**
 * The configuration of the publish: the one given, with each limit it
 * leaves out taken from the manifest when the manifest sets it.
 */
function publishConfig(manifest: FunctionManifest, given: VersionConfig | undefined): VersionConfig | undefined {
  const config: VersionConfig = { ...given };
  const limits = manifest.limits ?? {};
  if (config.timeout_ms === undefined && isSet(limits.timeoutMs)) {
    config.timeout_ms = limits.timeoutMs;
  }
  if (config.memory_mb === undefined && isSet(limits.memoryMb)) {
    config.memory_mb = limits.memoryMb;
  }
  if (config.max_concurrency === undefined && isSet(limits.maxConcurrency)) {
    config.max_concurrency = limits.maxConcurrency;
  }
  return Object.keys(config).length === 0 ? undefined : config;
}

function isSet(limit: unknown): limit is number {
  return typeof limit === "number" && limit > 0;
}
