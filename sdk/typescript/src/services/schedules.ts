import type { CreateScheduleRequest, List, Schedule, UpdateScheduleRequest } from "../models.js";
import type { PageOptions, RequestOptions, WriteOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { Service } from "./service.js";

/** The schedules of the namespace, which run functions on an interval or a cron expression. */
export class SchedulesService extends Service {
  /** Creates a schedule (createSchedule). */
  async create(request: CreateScheduleRequest, options: WriteOptions = {}): Promise<Schedule> {
    return this.transport.json({
      method: "POST",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/schedules`,
      json: request,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Every schedule of the namespace, page after page (listSchedules). */
  list(options: PageOptions = {}): AsyncIterable<Schedule> {
    return eachItem(options, (page) => this.listPage(page));
  }

  /** One page of the schedules of the namespace (listSchedules). */
  async listPage(options: PageOptions = {}): Promise<List<Schedule>> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/schedules`,
      query: pageQuery(options),
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** A schedule (getSchedule). */
  async get(name: string, options: RequestOptions = {}): Promise<Schedule> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/schedules/${name}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /**
   * Replaces the rule, the overlap policy, the function and the payload of a
   * schedule; a field left out takes its default, as on create
   * (updateSchedule).
   */
  async update(name: string, request: UpdateScheduleRequest, options: WriteOptions = {}): Promise<Schedule> {
    return this.transport.json({
      method: "PUT",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/schedules/${name}`,
      json: request,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /** Deletes a schedule and its rule on codeQ (deleteSchedule). */
  async delete(name: string, options: RequestOptions = {}): Promise<void> {
    return this.transport.empty({
      method: "DELETE",
      path: path`/v1/tenants/${this.tenant}/namespaces/${this.namespace}/schedules/${name}`,
      signal: options.signal,
      requestId: options.requestId,
    });
  }
}
