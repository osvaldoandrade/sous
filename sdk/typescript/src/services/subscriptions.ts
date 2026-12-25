import type { CreateSubscriptionRequest, List, Subscription, UpdateSubscriptionRequest } from "../models.js";
import type { PageOptions, RequestOptions, WriteOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** The codeQ subscriptions of the namespace, which run functions for the messages of a topic. */
export class SubscriptionsService extends Service {
  /** Creates a subscription (createSubscription). */
  async create(request: CreateSubscriptionRequest, options: WriteOptions = {}): Promise<Subscription> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/subscriptions`,
      json: request,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Every subscription of the namespace, page after page (listSubscriptions). */
  list(options: PageOptions = {}): AsyncIterable<Subscription> {
    return eachItem(options, (page) => this.listPage(page));
  }

  /** One page of the subscriptions of the namespace (listSubscriptions). */
  async listPage(options: PageOptions = {}): Promise<List<Subscription>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/subscriptions`,
      query: pageQuery(options),
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** A subscription (getSubscription). */
  async get(name: string, options: RequestOptions = {}): Promise<Subscription> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/subscriptions/${name}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Replaces the topic, filter, function, mode and concurrency of a subscription (updateSubscription). */
  async update(name: string, request: UpdateSubscriptionRequest, options: WriteOptions = {}): Promise<Subscription> {
    return this.transport.json({
      method: "PUT",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/subscriptions/${name}`,
      json: request,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Deletes a subscription (deleteSubscription). */
  async delete(name: string, options: RequestOptions = {}): Promise<void> {
    return this.transport.empty({
      method: "DELETE",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/subscriptions/${name}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Starts delivering the messages of the topic again (enableSubscription). */
  async enable(name: string, options: WriteOptions = {}): Promise<Subscription> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/subscriptions/${name}:enable`,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Stops delivering the messages of the topic (disableSubscription). */
  async disable(name: string, options: WriteOptions = {}): Promise<Subscription> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/subscriptions/${name}:disable`,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }
}
