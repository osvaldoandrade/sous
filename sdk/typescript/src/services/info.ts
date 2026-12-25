import type { Info } from "../models.js";
import type { RequestOptions } from "../options.js";
import { Service } from "./service.js";

/** What the server is and can do. */
export class InfoService extends Service {
  /** `GET /v1/info` (getInfo): the release, the API version, limits and features. Needs no token. */
  async get(options: RequestOptions = {}): Promise<Info> {
    return this.transport.json({ method: "GET", path: "/v1/info", anonymous: true, signal: options.signal, requestId: options.requestId });
  }
}
