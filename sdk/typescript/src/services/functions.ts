import { bytesOf, toBase64 } from "../bytes.js";
import { deployFunction, type DeployOptions, type DeployResult, type FunctionSource } from "../deploy.js";
import type { CreateFunctionRequest, DraftUploaded, FunctionDetail, FunctionRecord, List } from "../models.js";
import type { PageOptions, RequestOptions, WriteOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { AliasesService } from "./aliases.js";
import { Service, type ServiceContext } from "./service.js";
import { VersionsService } from "./versions.js";

/** The options of a read of a function. */
export interface GetFunctionOptions extends RequestOptions {
  /** Also return a function whose delete has not finished, with `deleted_at_ms` set. */
  includeDeleted?: boolean | undefined;
}

/** A draft given as its files, sent as JSON with each file in base64. */
export interface DraftFiles {
  /** The files of the bundle by their paths in it: bytes, or text in UTF-8. */
  files: Readonly<Record<string, Uint8Array | string>>;
}

/** A draft given as an archive of its files. */
export interface DraftArchive {
  /** The archive, such as `tar -C dir -czf bundle.tar.gz .` makes. */
  archive: Uint8Array | ArrayBuffer | Blob;
  /** tar.gz (the default) or tar. */
  format?: "tar.gz" | "tar";
}

/** The content of a draft. */
export type DraftContent = DraftFiles | DraftArchive;

/** The functions of the namespace. */
export class FunctionsService extends Service {
  readonly #versions: VersionsService;
  readonly #aliases: AliasesService;

  constructor(context: ServiceContext) {
    super(context);
    this.#versions = new VersionsService(context);
    this.#aliases = new AliasesService(context);
  }

  /**
   * Creates a function (createFunction). The same request again answers the
   * function that exists; one with another runtime, entry or handler is
   * CS_ALREADY_EXISTS.
   */
  async create(request: CreateFunctionRequest, options: WriteOptions = {}): Promise<FunctionRecord> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions`,
      json: request,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Every function of the namespace, by name, page after page (listFunctions). */
  list(options: PageOptions = {}): AsyncIterable<FunctionRecord> {
    return eachItem(options, (page) => this.listPage(page));
  }

  /** One page of the functions of the namespace (listFunctions). */
  async listPage(options: PageOptions = {}): Promise<List<FunctionRecord>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions`,
      query: pageQuery(options),
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** A function, its aliases and its latest version (getFunction). */
  async get(name: string, options: GetFunctionOptions = {}): Promise<FunctionDetail> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}`,
      query: { include_deleted: options.includeDeleted === true ? "true" : undefined },
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Deletes a function, what triggers it, its aliases and versions (deleteFunction). */
  async delete(name: string, options: RequestOptions = {}): Promise<void> {
    return this.transport.empty({
      method: "DELETE",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /**
   * Uploads the bundle of a future version (uploadDraft): its files, sent as
   * JSON with each in base64, or an archive, sent as it is.
   */
  async uploadDraft(name: string, draft: DraftContent, options: WriteOptions = {}): Promise<DraftUploaded> {
    const target = path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/draft`;
    if ("archive" in draft) {
      return this.transport.json({
        method: "PUT",
        path: target,
        body: draft.archive,
        headers: { "content-type": draft.format === "tar" ? "application/x-tar" : "application/gzip" },
        idempotencyKey: options.idempotencyKey,
        signal: options.signal,
        requestId: options.requestId,
      });
    }
    const files: Record<string, string> = {};
    for (const [file, content] of Object.entries(draft.files)) {
      files[file] = toBase64(bytesOf(content));
    }
    return this.transport.json({
      method: "PUT",
      path: target,
      json: { files },
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /**
   * Publishes a function from its files, as `cs fn publish` does after
   * `cs fn create` and `cs fn draft upload`: creates the function when it is
   * missing, uploads the draft, publishes it with the limits the manifest
   * sets, then points the alias at the new version. The files must hold
   * manifest.json. The function is the one options names, or else the one
   * the manifest names in its `name`: without both, it throws a TypeError
   * before it sends anything. `deploy` of `@osvaldoandrade/sous/node` reads
   * the files from a directory, whose name it takes then.
   */
  async deploy(source: FunctionSource, options: DeployOptions = {}): Promise<DeployResult> {
    return deployFunction(
      { functions: this, versions: this.#versions, aliases: this.#aliases },
      { tenant: this.tenant, namespace: this.namespace },
      source,
      options,
    );
  }
}
