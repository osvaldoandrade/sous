import { holdFor, untilFinal } from "../awaiting.js";
import { SousError, SousNetworkError } from "../errors.js";
import { isRecord, parseJson } from "../json.js";
import { linesOf } from "../lines.js";
import type { ActivationLogs, LogEntry, LogTrailer } from "../models.js";
import type { PageOptions, RequestOptions } from "../options.js";
import { pageQuery } from "../pages.js";
import { path } from "../paths.js";
import { sleep } from "../retry.js";
import type { Call } from "../transport.js";
import { ActivationsService } from "./activations.js";
import { Service, type ServiceContext } from "./service.js";

// The log of an activation is stored with its final state or right after
// it. A follower that finds the activation final and its log not yet whole
// reads again after these pauses, then stops.
const settlePausesMs: readonly number[] = [100, 200, 400, 800];

/** The options of a read of a log as entries. */
export interface LogReadOptions extends RequestOptions {
  /** The offset to start at: a `next_cursor` of the log. Default: its first line. */
  cursor?: string | undefined;
  /** The lines of each page, 1 to 500. The server's default is 100. */
  limit?: number | undefined;
}

/**
 * The logs of the activations of the tenant. A log pages by line offsets:
 * `listPage` returns the JSON page of the operation, and `list` and `follow`
 * yield its entries, each with its offset, from its NDJSON form.
 */
export class LogsService extends Service {
  readonly #activations: ActivationsService;

  constructor(context: ServiceContext) {
    super(context);
    this.#activations = new ActivationsService(context);
  }

  /**
   * One page of the log, as the operation answers it (getActivationLogs):
   * `chunks`, `next_cursor`, empty after the last page, and `truncated`.
   * While the activation is queued or running its log reads as empty: it is
   * stored whole when the function returns.
   */
  async listPage(activationId: string, options: PageOptions = {}): Promise<ActivationLogs> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/activations/${activationId}/logs`,
      query: pageQuery(options),
      signal: options.signal,
    });
  }

  /**
   * Every line of the log there is now, page after page, with its offset
   * (getActivationLogs as NDJSON). It ends at the end of the log, and does
   * not wait for an activation that runs: `follow` does.
   */
  async *list(activationId: string, options: LogReadOptions = {}): AsyncIterable<LogEntry> {
    let cursor = options.cursor === "" ? undefined : options.cursor;
    for (;;) {
      const { trailer, entries } = yield* this.#page(activationId, cursor, options);
      if (trailer.eof || entries === 0 || trailer.next_cursor === "") {
        return;
      }
      cursor = trailer.next_cursor;
    }
  }

  /**
   * Every line of the log, as it becomes readable, until the log is whole
   * (getActivationLogs as NDJSON). Each page streams through the body of its
   * answer and ends with its trailer. While the activation runs, the follower
   * waits for it to be final, then reads its log to the end. The signal, or
   * leaving the loop, stops it.
   */
  async *follow(activationId: string, options: LogReadOptions = {}): AsyncIterable<LogEntry> {
    const { signal } = options;
    let cursor = options.cursor === "" ? undefined : options.cursor;
    let final = false;
    let settling = 0;
    for (;;) {
      const { trailer, entries } = yield* this.#page(activationId, cursor, options);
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

  /**
   * The entries of one NDJSON page of the log, as they arrive. It returns the
   * trailer of the page and how many entries it held.
   */
  async *#page(
    activationId: string,
    cursor: string | undefined,
    options: LogReadOptions,
  ): AsyncGenerator<LogEntry, { trailer: LogTrailer; entries: number }, undefined> {
    const { signal } = options;
    const call: Call = {
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/activations/${activationId}/logs`,
      query: { format: "ndjson", cursor, limit: options.limit },
      accept: "application/x-ndjson",
      signal,
    };
    const response = await this.transport.request(call);
    let entries = 0;
    try {
      for await (const line of linesOf(response.body)) {
        const value = parseJson(line);
        if (isTrailer(value)) {
          return { trailer: value, entries };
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
    throw new SousError(`the log of activation ${activationId} broke off before its trailer`);
  }
}

function isEntry(value: unknown): value is LogEntry {
  return isRecord(value) && typeof value["offset"] === "number" && typeof value["line"] === "string";
}

function isTrailer(value: unknown): value is LogTrailer {
  return isRecord(value) && typeof value["eof"] === "boolean";
}
