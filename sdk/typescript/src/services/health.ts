import type { HealthStatus, ReadyStatus } from "../models.js";
import type { RequestOptions } from "../options.js";
import { Service } from "./service.js";

/** Whether the control plane is alive and ready. Neither call needs a token. */
export class HealthService extends Service {
  /** `GET /healthz` (getHealth): answers while the process serves HTTP. */
  async live(options: RequestOptions = {}): Promise<HealthStatus> {
    return this.transport.json({ method: "GET", path: "/healthz", anonymous: true, signal: options.signal, requestId: options.requestId });
  }

  /** `GET /readyz` (getReadiness): answers when CefasDB and codeQ do; a SousApiError otherwise. */
  async ready(options: RequestOptions = {}): Promise<ReadyStatus> {
    return this.transport.json({ method: "GET", path: "/readyz", anonymous: true, signal: options.signal, requestId: options.requestId });
  }
}
