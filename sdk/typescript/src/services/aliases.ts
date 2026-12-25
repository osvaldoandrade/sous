import type { Alias, List } from "../models.js";
import type { PageOptions, RequestOptions, WriteOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** The aliases of the functions of the namespace: labels that point at versions. */
export class AliasesService extends Service {
  /** Points the alias at a published version (setAlias). */
  async set(name: string, alias: string, version: number, options: WriteOptions = {}): Promise<Alias> {
    return this.transport.json({
      method: "PUT",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/aliases/${alias}`,
      json: { version },
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** An alias of the function (getAlias). */
  async get(name: string, alias: string, options: RequestOptions = {}): Promise<Alias> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/aliases/${alias}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Every alias of the function, by name, page after page (listAliases). */
  list(name: string, options: PageOptions = {}): AsyncIterable<Alias> {
    return eachItem(options, (page) => this.listPage(name, page));
  }

  /** One page of the aliases of the function (listAliases). */
  async listPage(name: string, options: PageOptions = {}): Promise<List<Alias>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/aliases`,
      query: pageQuery(options),
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Deletes an alias; the version stays (deleteAlias). */
  async delete(name: string, alias: string, options: RequestOptions = {}): Promise<void> {
    return this.transport.empty({
      method: "DELETE",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}/aliases/${alias}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }
}
