import type { AuditEvent, List } from "../models.js";
import type { PageOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** Which audit events a list selects. Every field is optional. */
export interface AuditFilter extends PageOptions {
  /** Events at or after this time, in UNIX milliseconds. */
  since?: number | undefined;
  /** Events of this subject. */
  actor?: string | undefined;
  /** Events of this action, such as `function.delete`. */
  action?: string | undefined;
}

/** The audit history of the tenant. */
export class AuditService extends Service {
  /** Every event the filter selects, page after page (getAuditHistory). */
  list(filter: AuditFilter = {}): AsyncIterable<AuditEvent> {
    return eachItem(filter, (page) => this.listPage(page));
  }

  /** One page of the events the filter selects (getAuditHistory). */
  async listPage(filter: AuditFilter = {}): Promise<List<AuditEvent>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/audit`,
      query: { since: filter.since, actor: filter.actor, action: filter.action, ...pageQuery(filter) },
      signal: filter.signal,
      requestId: filter.requestId,
    });
  }
}
