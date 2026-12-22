import { NoTenantError } from "../errors.js";
import type { Transport } from "../transport.js";

/** What the services of one client share: how to send, and where. */
export interface ServiceContext {
  readonly transport: Transport;
  /** The tenant, or "" for a client that has none yet. */
  readonly tenant: string;
  readonly namespace: string;
}

/** The base of the services of a client. */
export abstract class Service {
  protected readonly context: ServiceContext;

  constructor(context: ServiceContext) {
    this.context = context;
  }

  protected get transport(): Transport {
    return this.context.transport;
  }

  /** The tenant of the client. A call that names it fails, unsent, while there is none. */
  protected get tenant(): string {
    if (this.context.tenant === "") {
      throw new NoTenantError();
    }
    return this.context.tenant;
  }

  protected get namespace(): string {
    return this.context.namespace;
  }
}
