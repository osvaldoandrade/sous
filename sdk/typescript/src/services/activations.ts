import { waitParam } from "../awaiting.js";
import type { Activation, ActivationTree, List } from "../models.js";
import type { PageOptions, RequestOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** Which activations a list selects. Every field is optional. */
export interface ActivationFilter extends PageOptions {
  /** Activations of functions of this namespace. */
  namespace?: string | undefined;
  /** Activations of functions of this name. */
  function?: string | undefined;
  /** Activations with this status, such as success, error or timeout. */
  status?: string | undefined;
  /** Activations that started at or after this time, in UNIX milliseconds. */
  since?: number | undefined;
  /** Activations that started before this time, in UNIX milliseconds. */
  until?: number | undefined;
}

/** The options of a read of an activation. */
export interface GetActivationOptions extends RequestOptions {
  /**
   * How long the server holds the answer while the activation is queued or
   * running: a duration such as `30s`, or a number of seconds, cut to 60. A
   * number of seconds that is not whole goes in milliseconds, 0.5 as `500ms`,
   * since the server reads whole seconds or a duration.
   */
  wait?: string | number | undefined;
}

/** The activations of the tenant: the records of the runs of its functions. */
export class ActivationsService extends Service {
  /** Every finished activation the filter selects, newest first, page after page (listActivations). */
  list(filter: ActivationFilter = {}): AsyncIterable<Activation> {
    return eachItem(filter, (page) => this.listPage(page));
  }

  /** One page of the finished activations the filter selects (listActivations). */
  async listPage(filter: ActivationFilter = {}): Promise<List<Activation>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/activations`,
      query: {
        namespace: filter.namespace,
        function: filter.function,
        status: filter.status,
        since: filter.since,
        until: filter.until,
        ...pageQuery(filter),
      },
      signal: filter.signal,
      requestId: filter.requestId,
    });
  }

  /** An activation (getActivation); with wait, once it is final or the wait is over. */
  async get(activationId: string, options: GetActivationOptions = {}): Promise<Activation> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/activations/${activationId}`,
      query: { wait: waitParam(options.wait) },
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** The tree of the activations an activation started (getActivationTree). */
  async tree(activationId: string, options: RequestOptions = {}): Promise<ActivationTree> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/activations/${activationId}/tree`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }
}
