import type { List, PublishVersionRequest, Version, VersionPublished } from "../models.js";
import type { PageOptions, RequestOptions, WriteOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** The options of a publish. */
export interface PublishOptions extends WriteOptions {
  /**
   * The X-CS-Signature header, `<kid>:<signature>`: the tenant's active
   * signing key and the Ed25519 signature of the version.
   */
  signature?: string | undefined;
}

/** The options of a read of an SBOM. */
export interface SbomOptions extends RequestOptions {
  /** text (the default) for the JSON document as a string, bytes for it as stored. */
  as?: "text" | "bytes";
}

/** The published versions of the functions of the namespace. */
export class VersionsService extends Service {
  /**
   * Publishes a draft as the next version of the function (publishVersion).
   * A publish repeated after it ended answers the version it made.
   */
  async publish(name: string, request: PublishVersionRequest, options: PublishOptions = {}): Promise<VersionPublished> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/versions`,
      json: request,
      headers: options.signature === undefined ? undefined : { "x-cs-signature": options.signature },
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Every version of the function, oldest first, page after page (listVersions). */
  list(name: string, options: PageOptions = {}): AsyncIterable<Version> {
    return eachItem(options, (page) => this.listPage(name, page));
  }

  /** One page of the versions of the function (listVersions). */
  async listPage(name: string, options: PageOptions = {}): Promise<List<Version>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/versions`,
      query: pageQuery(options),
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** A version of the function (getVersion). */
  async get(name: string, version: number, options: RequestOptions = {}): Promise<Version> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/versions/${version}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** The CycloneDX 1.5 SBOM of a version, as text (getVersionSBOM). */
  sbom(name: string, version: number, options?: SbomOptions & { as?: "text" }): Promise<string>;
  /** The CycloneDX 1.5 SBOM of a version, as the bytes stored (getVersionSBOM). */
  sbom(name: string, version: number, options: SbomOptions & { as: "bytes" }): Promise<Uint8Array>;
  async sbom(name: string, version: number, options: SbomOptions = {}): Promise<string | Uint8Array> {
    const call = {
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/versions/${version}/sbom`,
      accept: "application/vnd.cyclonedx+json",
      signal: options.signal,
      requestId: options.requestId,
    };
    return options.as === "bytes"
      ? this.transport.receive(call, async (response) => new Uint8Array(await response.arrayBuffer()))
      : this.transport.receive(call, (response) => response.text());
  }
}
