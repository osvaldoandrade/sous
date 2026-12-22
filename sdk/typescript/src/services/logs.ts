import { holdFor, untilFinal } from "../awaiting.js";
import { SousError, SousNetworkError } from "../errors.js";
import { isRecord, parseJson } from "../json.js";
import { linesOf } from "../lines.js";
import type { ActivationLogs, List, LogEntry, LogTrailer } from "../models.js";
import type { PageOptions } from "../options.js";
import { eachItem, pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { sleep } from "../retry.js";
import type { Call } from "../transport.js";
import { ActivationsService } from "./activations.js";
import { Service, type ServiceContext } from "./service.js";

/** A page of the log of an activation. */
export interface LogPage extends List<LogEntry> {
  /** The log reached its size limit and was cut. */
  truncated: boolean;
}

// The log of an activation is stored with its final state or right after
// it. A follower that finds the activation final and its log not yet whole
// reads again after these pauses, then stops.
const settlePausesMs: readonly number[] = [100, 200, 400, 800];

/** The logs of the activations of the tenant. */
export class LogsService extends Service {
  readonly #activations: ActivationsService;

  constructor(context: ServiceContext) {
    super(context);
    this.#activations = new ActivationsService(context);
  }

  /** Every line of the log there is now, page after page (getActivationLogs). */
  list(activationId: string, options: PageOptions = {}): AsyncIterable<LogEntry> {
    return eachItem(options, (page) => this.listPage(activationId, page));
  }

  /**
   * One page of the log (getActivationLogs). While the activation is queued
   * or running its log reads as empty: it is stored whole when the function
   * returns.
   */
  async listPage(activationId: string, options: PageOptions = {}): Promise<LogPage> {
    const page = await this.transport.json<ActivationLogs>({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/activations/${activationId}/logs`,
      query: pageQuery(options),
      signal: options.signal,
    });
    // cursor is the offset after the page, so the page starts that many lines before.
    const after = Number.parseInt(page.cursor, 10);
    const first = Number.isSafeInteger(after) ? Math.max(0, after - page.chunks.length) : offsetOf(options.cursor);
    return {
      items: page.chunks.map((line, i) => ({ offset: first + i, line })),
      next_cursor: page.next_cursor,
      truncated: page.truncated,
    };
  }

  /**
   * Every line of the log, as it becomes readable, until the log is whole
   * (getActivationLogs as ndjson). Each page streams through the body of its
   * answer and ends with its trailer. While the activation runs, the follower
   * waits for it to be final, then reads its log to the end. The signal, or
   * leaving the loop, stops it.
   */
  async *follow(activationId: string, options: PageOptions = {}): AsyncIterable<LogEntry> {
    const { signal } = options;
    let cursor = options.cursor === "" ? undefined : options.cursor;
    let final = false;
    let settling = 0;
    for (;;) {
      const call: Call = {
        method: "GET",
        path: path`/v1/tenants/${this.tenant}/activations/${activationId}/logs`,
        query: { format: "ndjson", cursor, limit: options.limit },
        accept: "application/x-ndjson",
        signal,
      };
      const response = await this.transport.request(call);
      let trailer: LogTrailer | undefined;
      let entries = 0;
      try {
        for await (const line of linesOf(response.body)) {
          const value = parseJson(line);
          if (isTrailer(value)) {
            trailer = value;
            break;
          }
          if (!isEntry(value)) {
            throw new SousError(`the log of activation ${activationId} has a line that is neither an entry nor a trailer: ${line.slice(0, 200)}`);
          }
          entries++;
          yield value;
        }
      } catch (error) {
        if (error instanceof SousError || signal?.aborted === true) {
          throw error;
        }
        throw new SousNetworkError("GET", this.transport.url(call), error);
      }
      if (trailer === undefined) {
        throw new SousError(`the log of activation ${activationId} broke off before its trailer`);
      }
      if (trailer.eof) {
        return;
      }
      if (trailer.next_cursor !== "") {
        cursor = trailer.next_cursor;
      }
      if (entries > 0) {
        continue;
      }
      if (!final) {
        await untilFinal(() => this.#activations.get(activationId, { wait: holdFor, signal }), signal);
        final = true;
        continue;
      }
      const pause = settlePausesMs[settling++];
      if (pause === undefined) {
        return;
      }
      await sleep(pause, signal);
    }
  }
}

function isEntry(value: unknown): value is LogEntry {
  return isRecord(value) && typeof value["offset"] === "number" && typeof value["line"] === "string";
}

function isTrailer(value: unknown): value is LogTrailer {
  return isRecord(value) && typeof value["eof"] === "boolean";
}

// The offset a log cursor names, as the control plane reads it.
function offsetOf(cursor: string | undefined): number {
  const offset = Number.parseInt(cursor ?? "", 10);
  return Number.isSafeInteger(offset) && offset > 0 ? offset : 0;
}
