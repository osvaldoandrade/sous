import type { AppliedEgressPolicy, PutEgressPolicyRequest } from "../models.js";
import type { RequestOptions, WriteOptions } from "../options.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** The egress policy of the tenant: the hosts its functions may reach. */
export class EgressService extends Service {
  /** The policy in force (getEgressPolicy). */
  async get(options: RequestOptions = {}): Promise<AppliedEgressPolicy> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/egress-policy`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Replaces the policy (putEgressPolicy). */
  async put(policy: PutEgressPolicyRequest, options: WriteOptions = {}): Promise<AppliedEgressPolicy> {
    return this.transport.json({
      method: "PUT",
      path: path`/v1/tenants/${this.tenant}/egress-policy`,
      json: policy,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }
}
