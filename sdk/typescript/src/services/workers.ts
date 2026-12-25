import type { CreateWorkerBindingRequest, List, WorkerBinding } from "../models.js";
import type { PageOptions, RequestOptions, WriteOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** The Cadence worker bindings of the namespace, which run functions as activities and workflows. */
export class WorkersService extends Service {
  /** Creates a worker binding (createWorkerBinding). */
  async create(request: CreateWorkerBindingRequest, options: WriteOptions = {}): Promise<WorkerBinding> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/cadence/workers`,
      json: request,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Every worker binding of the namespace, page after page (listWorkerBindings). */
  list(options: PageOptions = {}): AsyncIterable<WorkerBinding> {
    return eachItem(options, (page) => this.listPage(page));
  }

  /** One page of the worker bindings of the namespace (listWorkerBindings). */
  async listPage(options: PageOptions = {}): Promise<List<WorkerBinding>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/cadence/workers`,
      query: pageQuery(options),
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** A worker binding (getWorkerBinding). */
  async get(name: string, options: RequestOptions = {}): Promise<WorkerBinding> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/cadence/workers/${name}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Replaces a worker binding; the name of the request must be the binding's (updateWorkerBinding). */
  async update(name: string, request: CreateWorkerBindingRequest, options: WriteOptions = {}): Promise<WorkerBinding> {
    return this.transport.json({
      method: "PUT",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/cadence/workers/${name}`,
      json: request,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Deletes a worker binding (deleteWorkerBinding). */
  async delete(name: string, options: RequestOptions = {}): Promise<void> {
    return this.transport.empty({
      method: "DELETE",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/cadence/workers/${name}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }
}
