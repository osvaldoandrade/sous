import type { Transport } from "../transport.js";

/** What the services of one client share: how to send, and where. */
export interface ServiceContext {
  readonly transport: Transport;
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

  protected get tenant(): string {
    return this.context.tenant;
  }

  protected get namespace(): string {
    return this.context.namespace;
  }
}
