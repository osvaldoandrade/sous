import type { RotatedSigningKey, SigningKey } from "../models.js";
import type { RequestOptions, WriteOptions } from "../options.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** The signing keys of the tenant, which sign its versions. */
export class SigningKeysService extends Service {
  /**
   * Makes a new active key and returns it with its private key, which the
   * server does not keep (rotateSigningKey). It is never retried, and takes
   * no Idempotency-Key, which the server ignores for a rotation: a repeat
   * would make another key.
   */
  async rotate(options: RequestOptions = {}): Promise<RotatedSigningKey> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/signing-keys/rotate`,
      noRetry: true,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** The active key (getActiveSigningKey). */
  async active(options: RequestOptions = {}): Promise<SigningKey> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/signing-keys/active`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Revokes a key for good: the versions it signed stop running, and a publish it signs is refused (revokeSigningKey). */
  async revoke(kid: string, options: WriteOptions = {}): Promise<SigningKey> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/signing-keys/${kid}:revoke`,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }
}
