import type { LoginInfo, Whoami } from "../models.js";
import type { RequestOptions } from "../options.js";
import { Service } from "./service.js";

/** The identity provider and the caller. */
export class AuthService extends Service {
  /** `GET /v1/auth/provider` (getLoginInfo): where tokens come from. Needs no token. */
  async provider(options: RequestOptions = {}): Promise<LoginInfo> {
    return this.transport.json({ method: "GET", path: "/v1/auth/provider", anonymous: true, signal: options.signal, requestId: options.requestId });
  }

  /** `GET /v1/auth/whoami` (getWhoami): how the control plane reads the token. */
  async whoami(options: RequestOptions = {}): Promise<Whoami> {
    return this.transport.json({ method: "GET", path: "/v1/auth/whoami", signal: options.signal, requestId: options.requestId });
  }
}
