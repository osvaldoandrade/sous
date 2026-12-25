import { holdFor, untilFinal } from "../awaiting.js";
import type { Activation, InvokeAPIRequest, InvokeQueued, InvokeResult } from "../models.js";
import type { RequestOptions, WriteOptions } from "../options.js";
import { path, subpath } from "../paths.js";
import { discard, envelopeError, type HeaderMap, type RequestBody } from "../transport.js";
import { ActivationsService } from "./activations.js";
import { Service, type ServiceContext } from "./service.js";

/** What to run: `ref` names the alias or the version, and `event` is the input. */
export type InvokeRequest = Omit<InvokeAPIRequest, "mode">;

/** A request to a function through the gateway. */
export interface HttpInvokeOptions extends WriteOptions {
  /** The HTTP method. Default GET. */
  method?: string | undefined;
  /** The rest of the path after the reference, such as `users/42`; the function reads it in rawPath. */
  path?: string | undefined;
  query?: Readonly<Record<string, string | number | boolean>> | URLSearchParams | undefined;
  headers?: HeaderMap | undefined;
  body?: RequestBody | undefined;
}

/** Runs the functions of the namespace. */
export class InvocationsService extends Service {
  readonly #activations: ActivationsService;

  constructor(context: ServiceContext) {
    super(context);
    this.#activations = new ActivationsService(context);
  }

  /**
   * Runs a function and waits for it (invokeFunction, mode sync). A function
   * that ran and failed is no error: the result has the status `error` and
   * the error of the function. A function that ran out of time is a
   * SousApiError, CS_RUNTIME_TIMEOUT, which is never retried.
   */
  async sync(name: string, request: InvokeRequest, options: WriteOptions = {}): Promise<InvokeResult> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}:invoke`,
      json: { ...request, mode: "sync" },
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /**
   * Queues a run of a function and answers at once with the id of its
   * activation (invokeFunction, mode async). `wait` reads its outcome.
   */
  async async(name: string, request: InvokeRequest, options: WriteOptions = {}): Promise<InvokeQueued> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/functions/${name}:invoke`,
      json: { ...request, mode: "async" },
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /**
   * Waits until an activation is final, success, error or timeout, and
   * returns it (getActivation with ?wait=, asked again while it is queued or
   * running). The signal ends the wait.
   */
  async wait(activationId: string, options: RequestOptions = {}): Promise<Activation> {
    const { signal, requestId } = options;
    return untilFinal(() => this.#activations.get(activationId, { wait: holdFor, signal, requestId }), signal);
  }

  /**
   * Sends a request to a function through the gateway (invokeWeb*), at the
   * gatewayUrl of the client, and returns what the function answered, whatever
   * its status. An error of the gateway itself, such as a refused token or a
   * function that is not there or ran out of time, is a SousApiError. The
   * gateway marks the answers of functions with X-CS-Answer-From, so a function
   * may answer in the error envelope of Sous; without the mark, as from an
   * older gateway, an answer is the gateway's error only with a status of 400
   * or more, a JSON content type and an envelope whose code starts with CS_.
   */
  async http(name: string, ref: string | number, options: HttpInvokeOptions = {}): Promise<Response> {
    const method = (options.method ?? "GET").toUpperCase();
    if (options.body !== undefined && (method === "GET" || method === "HEAD")) {
      throw new TypeError(`a ${method} request cannot have a body: pass method`);
    }
    let target = path`/v1/web/${this.tenant}/${this.namespace}/${name}/${ref}`;
    if (options.path !== undefined && options.path !== "") {
      target += `/${subpath(options.path)}`;
    }
    const response = await this.transport.send({
      gateway: true,
      method,
      path: target,
      query: options.query,
      headers: options.headers,
      body: options.body,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
    if (response.ok) {
      return response;
    }
    const error = await envelopeError(response);
    if (error !== undefined) {
      await discard(response);
      throw error;
    }
    return response;
  }
}
