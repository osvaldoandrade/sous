import { firstPauseMs, heldAtLeastMs, holdFor, isPending, longestPauseMs } from "../awaiting.js";
import { SousApiError, SousError, SousNetworkError } from "../errors.js";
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
// reads it at once, then three more times at most, after these pauses, as
// the Go and Rust SDKs do, and stops.
const settlePausesMs: readonly number[] = [100, 200, 400];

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
   * While the activation is queued or running its log reads as the lines
   * written so far, when the version's logs are live, and as empty
   * otherwise: it is stored whole when the function returns.
   */
  async listPage(activationId: string, options: PageOptions = {}): Promise<ActivationLogs> {
    return this.transport.json({
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/activations/${activationId}/logs`,
      query: pageQuery(options),
      signal: options.signal,
      requestId: options.requestId,
    });
  }

  /**
   * Every line of the log there is now, page after page, with its offset
   * (getActivationLogs as NDJSON). It ends at the end of what is stored, the
   * trailer that says eof or a page without a line, and does not wait for an
   * activation that runs: `follow` does. A cursor that does not move ends it
   * too, so that a server that repeats itself is not read for ever.
   */
  async *list(activationId: string, options: LogReadOptions = {}): AsyncIterable<LogEntry> {
    let cursor = options.cursor === "" ? undefined : options.cursor;
    for (;;) {
      const { trailer, entries } = yield* this.#page(activationId, cursor, options);
      if (trailer.eof || entries === 0 || trailer.next_cursor === "" || trailer.next_cursor === cursor) {
        return;
      }
      cursor = trailer.next_cursor;
    }
  }

  /**
   * Every line of the log, as it becomes readable, until the log is whole
   * (getActivationLogs as NDJSON). Each page streams through the body of its
   * answer and ends with its trailer. While the activation runs, each read
   * asks the server to hold its answer until there is a line (`wait`), so
   * that the lines of a function whose log is live come as they are written;
   * after a page without one, the follower reads the activation to learn
   * whether it ended, and once it did, reads its log to the end, which is
   * stored with the end of the activation or right after it: after a page
   * without a line, three more times at most, 100, 200 and 400 ms apart. A
   * follower that read lines goes on while the activation is not on record
   * yet, as a call whose caller waits is not until it ends. The signal, or
   * leaving the loop, stops it.
   */
  async *follow(activationId: string, options: LogReadOptions = {}): AsyncIterable<LogEntry> {
    const { signal } = options;
    let cursor = options.cursor === "" ? undefined : options.cursor;
    let read = cursor !== undefined;
    let final = false;
    let settling = 0;
    let pause = firstPauseMs;
    for (;;) {
      const started = Date.now();
      const { trailer, entries } = yield* this.#page(activationId, cursor, options, final ? undefined : holdFor);
      if (trailer.eof) {
        return;
      }
      if (trailer.next_cursor !== "") {
        cursor = trailer.next_cursor;
      }
      if (entries > 0) {
        read = true;
        pause = firstPauseMs;
        continue;
      }
      if (final) {
        const settle = settlePausesMs[settling++];
        if (settle === undefined) {
          return;
        }
        await sleep(settle, signal);
        continue;
      }
      final = await this.#ended(activationId, read, options);
      // A server that answered at once, without holding the read, is not
      // asked again at once.
      if (final || Date.now() - started >= heldAtLeastMs) {
        continue;
      }
      await sleep(pause, signal);
      pause = Math.min(pause * 2, longestPauseMs);
    }
  }

  /**
   * Whether the activation ended, read at once. One that is not on record
   * has not, when the follower already read lines of its log.
   */
  async #ended(activationId: string, read: boolean, options: LogReadOptions): Promise<boolean> {
    try {
      return !isPending((await this.#activations.get(activationId, { signal: options.signal, requestId: options.requestId })).status);
    } catch (error) {
      if (read && error instanceof SousApiError && error.code === "CS_NOT_FOUND") {
        return false;
      }
      throw error;
    }
  }

  /**
   * The entries of one NDJSON page of the log, as they arrive. It returns the
   * trailer of the page and how many entries it held. A page whose answer
   * breaks off is read again, as the retry policy allows: the attempt after
   * it yields the entries after the last one yielded.
   */
  async *#page(
    activationId: string,
    cursor: string | undefined,
    options: LogReadOptions,
    wait?: string,
  ): AsyncGenerator<LogEntry, { trailer: LogTrailer; entries: number }, undefined> {
    const { signal } = options;
    const call: Call = {
      method: "GET",
      path: path`/v1/tenants/${this.tenant}/activations/${activationId}/logs`,
      query: { format: "ndjson", wait, cursor, limit: options.limit },
      accept: "application/x-ndjson",
      signal,
      requestId: options.requestId,
    };
    const attempts = this.transport.attempts(call);
    // The entries of the page, those of an attempt that broke off included,
    // and the offset of the last one.
    let entries = 0;
    let last: number | undefined;
    for (;;) {
      const response = await attempts.success();
      try {
        for await (const line of linesOf(response.body)) {
          const value = parseJson(line);
          if (isTrailer(value)) {
            return { trailer: value, entries };
          }
          if (!isRecord(value)) {
            throw new SousError(`the log of activation ${activationId} has a line that is not a JSON object: ${line.slice(0, 200)}`);
          }
          // v1 only grows: a line of another kind, which a later server may
          // add, is no line of the log. An entry that an attempt before
          // yielded is not yielded again.
          if (!isEntry(value) || (last !== undefined && value.offset <= last)) {
            continue;
          }
          entries++;
          last = value.offset;
          yield value;
        }
      } catch (error) {
        if (error instanceof SousError || signal?.aborted === true) {
          throw error;
        }
        await attempts.again(new SousNetworkError("GET", this.transport.url(call), error));
        continue;
      }
      // The answer ended whole, without its trailer.
      throw new SousError(`the log of activation ${activationId} broke off before its trailer`);
    }
  }
}

function isEntry(value: unknown): value is LogEntry {
  return isRecord(value) && typeof value["offset"] === "number" && typeof value["line"] === "string";
}

function isTrailer(value: unknown): value is LogTrailer {
  return isRecord(value) && typeof value["eof"] === "boolean";
}
