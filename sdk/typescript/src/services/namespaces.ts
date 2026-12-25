import type { List, Namespace } from "../models.js";
import type { PageOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** The namespaces of the tenant: those that hold a function. */
export class NamespacesService extends Service {
  /** Every namespace, page after page (listNamespaces). */
  list(options: PageOptions = {}): AsyncIterable<Namespace> {
    return eachItem(options, (page) => this.listPage(page));
  }

  /** One page of namespaces (listNamespaces). */
  async listPage(options: PageOptions = {}): Promise<List<Namespace>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces`,
      query: pageQuery(options),
      signal: options.signal,
      requestId: options.requestId,
    });
  }
}
