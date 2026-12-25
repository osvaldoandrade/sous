import { textOf } from "./bytes.js";
import { AnswerTooLargeError, SousError, SousNetworkError, apiErrorFromBody, parseEnvelope, parseRetryAfter, type SousApiError } from "./errors.js";
import { parseJson } from "./json.js";
import { linesOf } from "./lines.js";
import { backoff, retryableMethod, retryableStatus, sleep, type ResolvedRetryPolicy } from "./retry.js";
import type { TokenSource } from "./tokens.js";

/** The body of a request: text or bytes, which a retry can send again. */
export type RequestBody = string | Uint8Array | ArrayBuffer | Blob;

/** The headers of a request. */
export type HeaderMap = Headers | Readonly<Record<string, string>>;

/** A value of the query of a request; undefined leaves the parameter out. */
export type QueryValue = string | number | boolean | undefined;

// The most bytes of an answer the client reads itself, as the Go SDK reads
// them: a longer one is an AnswerTooLargeError.
const maxAnswerBytes = 32 * 1024 * 1024;

/** What every call of a client shares. */
export interface TransportConfig {
  readonly baseUrl: string;
  readonly gatewayUrl: string;
  readonly fetch: typeof fetch;
  readonly tokenSource: TokenSource | undefined;
  readonly retry: ResolvedRetryPolicy;
  readonly userAgent: string;
}

/** One call of the API. */
export interface Call {
  readonly method: string;
  /** The path, its segments already escaped. */
  readonly path: string;
  /** Sends the call to the gateway instead of the control plane. */
  readonly gateway?: boolean;
  readonly query?: Readonly<Record<string, QueryValue>> | URLSearchParams | undefined;
  readonly headers?: HeaderMap | undefined;
  readonly body?: RequestBody | undefined;
  /** A body sent as JSON. */
  readonly json?: unknown;
  readonly accept?: string;
  /** Sends the call without a token, for the routes that need none. */
  readonly anonymous?: boolean;
  readonly idempotencyKey?: string | undefined;
  /** Never sends the call twice, even with an Idempotency-Key: a rotation of a signing key. */
  readonly noRetry?: boolean;
  /** The X-Request-Id of every request of the call. */
  readonly requestId?: string | undefined;
  readonly signal?: AbortSignal | undefined;
}

/** Sends the calls of a client: tokens, retries and errors. */
export class Transport {
  readonly config: TransportConfig;

  constructor(config: TransportConfig) {
    this.config = config;
  }

  /**
   * Sends a call and returns its last answer, whatever its status, for a
   * caller that reads its body itself: the answer of a function through the
   * gateway, which the SDK does not read. See Attempts for when the call is
   * sent again.
   */
  async send(call: Call): Promise<Response> {
    return this.attempts(call).answer();
  }

  /** The attempts of a call, for a caller that reads the body of its answer as it comes, as the reader of a log does. */
  attempts(call: Call): Attempts {
    return new Attempts(this.config, call, this.url(call));
  }

  /**
   * Sends a call, reads the whole body of its answer in 2xx, and gives it to
   * convert; an answer outside 2xx is thrown as its SousApiError. A body that
   * breaks off while it is read, that of an error too, is a SousNetworkError,
   * and a call that may be repeated is then sent again, as after a network
   * failure before any answer. A body longer than the client reads is an
   * AnswerTooLargeError, which no attempt follows.
   */
  async receive<T>(call: Call, convert: (body: Uint8Array, response: Response) => T): Promise<T> {
    const attempts = this.attempts(call);
    for (;;) {
      const response = await attempts.success();
      let body: Uint8Array;
      try {
        body = await attempts.whole(response);
      } catch (error) {
        await attempts.again(error);
        continue;
      }
      return convert(body, response);
    }
  }

  /** Sends a call and reads its JSON answer. */
  async json<T>(call: Call): Promise<T> {
    const { status, text } = await this.receive({ accept: "application/json", ...call }, (body, response) => ({
      status: response.status,
      text: textOf(body),
    }));
    const value = parseJson(text);
    if (value === undefined) {
      throw new SousError(`${call.method} ${this.url(call)} answered ${status} with a body that is not JSON`);
    }
    return value as T;
  }

  /** Sends a call whose answer has no body of interest, such as a delete: the body of an answer in 2xx is not read. */
  async empty(call: Call): Promise<void> {
    await discard(await this.attempts(call).success());
  }

  /** The URL of a call. */
  url(call: Call): string {
    const base = call.gateway === true ? this.config.gatewayUrl : this.config.baseUrl;
    const query = call.query instanceof URLSearchParams ? call.query : queryOf(call.query);
    const search = query.toString();
    return search === "" ? base + call.path : `${base}${call.path}?${search}`;
  }
}

/**
 * The attempts of one call, as many as the retry policy allows. A call that
 * may be repeated is sent again after an attempt that got no complete
 * answer: none at all, or one whose body broke off while it was read. It is
 * sent again after 429 or 503 too, and never after another status, nor after
 * an answer longer than the client reads, which the same request would get
 * again. A call
 * answered with 401 asks the token source for a new token once, then is sent
 * once more, on top of its attempts. Through the gateway, only its own
 * errors count for 401, 429 and 503 (see envelopeError): any other answer is
 * the function's, and is returned as it is. The answer to a HEAD has no body
 * to tell the two apart, so through the gateway a HEAD is tried again after a
 * network failure alone.
 */
export class Attempts {
  readonly #config: TransportConfig;
  readonly #call: Call;
  readonly #url: string;
  readonly #method: string;
  readonly #body: RequestBody | undefined;
  readonly #gateway: boolean;
  readonly #idempotencyKey: string | undefined;
  readonly #requestId: string | undefined;
  readonly #retryable: boolean;
  readonly #source: TokenSource | undefined;
  #attempt = 1;
  #renewed = false;
  #token: string | undefined;

  constructor(config: TransportConfig, call: Call, url: string) {
    this.#config = config;
    this.#call = call;
    this.#url = url;
    this.#method = call.method.toUpperCase();
    this.#body = call.json !== undefined ? JSON.stringify(call.json) : call.body;
    this.#gateway = call.gateway === true;
    this.#idempotencyKey = keyOf(call);
    this.#requestId = requestIdOf(call);
    this.#retryable = call.noRetry !== true && retryableMethod(this.#method, this.#idempotencyKey !== undefined, this.#gateway);
    this.#source = call.anonymous === true ? undefined : config.tokenSource;
  }

  /** Sends the call until it has an answer to keep, and returns it, whatever its status. */
  async answer(): Promise<Response> {
    const { retry } = this.#config;
    const { signal } = this.#call;
    const source = this.#source;
    for (;;) {
      signal?.throwIfAborted();
      if (source !== undefined && this.#token === undefined) {
        this.#token = await source.token({ signal });
      }
      const headers = headersOf(this.#config, this.#call, this.#token, this.#idempotencyKey, this.#requestId);
      let response: Response;
      try {
        response = await this.#config.fetch(this.#url, {
          method: this.#method,
          headers,
          ...(this.#retryable || !fetchRepeats() ? { body: this.#body as BodyInit | undefined } : sentOnce(this.#body, headers)),
          redirect: "manual",
          signal,
        });
      } catch (error) {
        if (signal?.aborted === true) {
          throw error;
        }
        await this.again(new SousNetworkError(this.#method, this.#url, error));
        continue;
      }
      const token = this.#token;
      if (response.status === 401 && source !== undefined && token !== undefined && !this.#renewed && (await this.#own(response))) {
        this.#renewed = true;
        const fresh = await source.token({ signal, refused: token });
        if (fresh !== token) {
          await discard(response);
          this.#token = fresh;
          continue;
        }
      }
      if (this.#retryable && retryableStatus(response.status) && this.#attempt < retry.maxAttempts && (await this.#own(response))) {
        const wait = parseRetryAfter(response.headers.get("retry-after")) ?? backoff(retry, this.#attempt);
        // A wait longer than the policy allows is the caller's to decide on:
        // the answer goes back with its Retry-After.
        if (wait > retry.maxBackoffMs) {
          return response;
        }
        await discard(response);
        // The signal ends the wait at once.
        await sleep(wait, signal);
        this.#attempt++;
        this.#token = undefined;
        continue;
      }
      return response;
    }
  }

  /**
   * The answer in 2xx: an answer outside 2xx is thrown as its SousApiError,
   * read from its body, which is sent again when that body breaks off.
   */
  async success(): Promise<Response> {
    for (;;) {
      const response = await this.answer();
      if (response.ok) {
        return response;
      }
      let body: Uint8Array;
      try {
        body = await this.whole(response);
      } catch (error) {
        await this.again(error);
        continue;
      }
      throw apiErrorFromBody(response, textOf(body));
    }
  }

  /**
   * The whole body of an answer, of maxAnswerBytes at most: a longer one is
   * not read past them, and is an AnswerTooLargeError. A body that breaks
   * off is a SousNetworkError.
   */
  async whole(response: Response): Promise<Uint8Array> {
    let body: Uint8Array | undefined;
    try {
      body = await readBounded(response, maxAnswerBytes);
    } catch (error) {
      throw this.#broken(error);
    }
    if (body === undefined) {
      throw new AnswerTooLargeError(this.#method, this.#url, maxAnswerBytes);
    }
    return body;
  }

  /**
   * The lines of the body of an answer, as they arrive, of maxAnswerBytes in
   * all at most, as whole reads them: past them, an AnswerTooLargeError, and
   * a body that breaks off is a SousNetworkError.
   */
  async *lines(response: Response): AsyncGenerator<string, void, undefined> {
    try {
      yield* linesOf(response.body, maxAnswerBytes, () => new AnswerTooLargeError(this.#method, this.#url, maxAnswerBytes));
    } catch (error) {
      throw this.#broken(error);
    }
  }

  /**
   * Called after an attempt that got no complete answer, with its
   * SousNetworkError: waits for the next attempt when the call may be
   * repeated and has one left, and throws error otherwise.
   */
  async again(error: unknown): Promise<void> {
    const { retry } = this.#config;
    if (!(error instanceof SousNetworkError) || !this.#retryable || this.#attempt >= retry.maxAttempts) {
      throw error;
    }
    await sleep(backoff(retry, this.#attempt), this.#call.signal);
    this.#attempt++;
    this.#token = undefined;
  }

  /**
   * The error of a read of a body that failed: a SousNetworkError for a body
   * that broke off. A call that was ended rejects with the reason of its
   * signal, and a SousError, such as an AnswerTooLargeError, is the SDK's own.
   */
  #broken(error: unknown): unknown {
    return this.#call.signal?.aborted === true || error instanceof SousError ? error : new SousNetworkError(this.#method, this.#url, error);
  }

  /** Whether an answer is the server's own, and not that of a function through the gateway. */
  async #own(response: Response): Promise<boolean> {
    return !this.#gateway || (this.#method !== "HEAD" && (await envelopeError(response)) !== undefined);
  }
}

/**
 * The whole body of an answer, or undefined when it holds more than limit
 * bytes: then the rest is not read.
 */
async function readBounded(response: Response, limit: number): Promise<Uint8Array | undefined> {
  const reader = response.body?.getReader();
  if (reader === undefined) {
    return new Uint8Array();
  }
  const chunks: Uint8Array[] = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) {
      break;
    }
    size += value.byteLength;
    if (size > limit) {
      // Not waited for: the cancel of a copy of a body, as envelopeError
      // reads, ends only once the body itself is read, by its caller.
      reader.cancel().catch(() => undefined);
      return undefined;
    }
    chunks.push(value);
  }
  const body = new Uint8Array(size);
  let at = 0;
  for (const chunk of chunks) {
    body.set(chunk, at);
    at += chunk.byteLength;
  }
  return body;
}

/** The headers of an attempt of a call. */
function headersOf(
  config: TransportConfig,
  call: Call,
  token: string | undefined,
  idempotencyKey: string | undefined,
  requestId: string | undefined,
): Headers {
  const headers = new Headers(call.headers);
  headers.set("user-agent", config.userAgent);
  if (call.accept !== undefined && !headers.has("accept")) {
    headers.set("accept", call.accept);
  }
  if (call.json !== undefined) {
    headers.set("content-type", "application/json");
  }
  // A source with no token to give says so with an empty one.
  if (token !== undefined && token !== "") {
    headers.set("authorization", `Bearer ${token}`);
  }
  if (idempotencyKey !== undefined) {
    headers.set("idempotency-key", idempotencyKey);
  }
  if (requestId !== undefined) {
    headers.set("x-request-id", requestId);
  }
  return headers;
}

/**
 * The error of an answer of the gateway that is the gateway's own, read from
 * a copy of its body, of which the client reads 32 MiB at most, or undefined
 * when the answer is the function's. The
 * gateway marks the answers of functions with X-CS-Answer-From. An answer
 * without the mark, as every answer of a gateway older than it, is the
 * gateway's only with a status of 400 or more, a JSON content type and the
 * error envelope with a code that starts with CS_: a function may answer
 * anything else, and its answer is never an error, a reason to renew a token
 * or a reason to send the request again.
 */
export async function envelopeError(response: Response): Promise<SousApiError | undefined> {
  if (response.status < 400 || response.headers.get("x-cs-answer-from") === "function" || !isJson(response.headers.get("content-type"))) {
    return undefined;
  }
  // An answer that breaks off, or that is longer than the client reads, is
  // no error of the gateway's: those are short.
  const body = await readBounded(response.clone(), maxAnswerBytes).catch(() => undefined);
  if (body === undefined) {
    return undefined;
  }
  const text = textOf(body);
  const envelope = parseEnvelope(text);
  if (envelope === undefined || !envelope.code.startsWith("CS_")) {
    return undefined;
  }
  return apiErrorFromBody(response, text);
}

/** Whether a Content-Type names JSON: application/json, or a type that ends in +json, whatever its case and its parameters. */
function isJson(contentType: string | null): boolean {
  const mediaType = (contentType ?? "").split(";", 1)[0]?.trim().toLowerCase() ?? "";
  return mediaType === "application/json" || mediaType.endsWith("+json");
}

/** Lets go of the body of an answer that is not read. */
export async function discard(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => undefined);
}

/**
 * The Idempotency-Key of a call, or undefined for a blank one: the server
 * takes it for none, so it must not make the call repeatable.
 */
function keyOf(call: Call): string | undefined {
  return call.idempotencyKey?.trim() === "" ? undefined : call.idempotencyKey;
}

/**
 * The X-Request-Id of a call, or undefined for an empty or blank one, which
 * the server takes for none. One that a header cannot hold is refused, as
 * the Rust SDK refuses it: anything but visible ASCII, spaces and tabs,
 * which fetch would send as other bytes or not at all.
 */
function requestIdOf(call: Call): string | undefined {
  const id = call.requestId;
  if (id === undefined || /^[ \t]*$/.test(id)) {
    return undefined;
  }
  if (!/^[\t\x20-\x7e]*$/.test(id)) {
    throw new TypeError(`the requestId ${JSON.stringify(id)} holds characters that a header cannot: only visible ASCII, spaces and tabs`);
  }
  return id;
}

/**
 * Whether the fetch of this runtime may send a request again on its own. That
 * of Deno does, once and whatever the method, when a connection it had used
 * before closes without an answer, although the server may have done the work.
 */
function fetchRepeats(): boolean {
  return "Deno" in globalThis;
}

/**
 * The body of a request that must not be sent twice, as a stream, which Deno
 * cannot send again; a request without a body gets an empty one. A stream has
 * no type of its own, so the headers get the one fetch gives the body.
 *
 * The stream of a Response alone does not do: Deno knows it, takes the bytes
 * it was made of and sends those. Hence the TransformStream.
 */
function sentOnce(body: RequestBody | undefined, headers: Headers): { body: ReadableStream | undefined; duplex: "half" } {
  const packed = new Response((body ?? new Uint8Array()) as BodyInit);
  const type = packed.headers.get("content-type");
  if (type !== null && !headers.has("content-type")) {
    headers.set("content-type", type);
  }
  return { body: packed.body?.pipeThrough(new TransformStream()), duplex: "half" };
}

function queryOf(query: Readonly<Record<string, QueryValue>> | undefined): URLSearchParams {
  const params = new URLSearchParams();
  for (const [name, value] of Object.entries(query ?? {})) {
    if (value !== undefined) {
      params.set(name, String(value));
    }
  }
  return params;
}
