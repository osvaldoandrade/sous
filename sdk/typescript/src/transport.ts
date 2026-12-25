import { SousError, SousNetworkError, apiErrorFromBody, apiErrorOf, parseEnvelope, parseRetryAfter, type SousApiError } from "./errors.js";
import { parseJson } from "./json.js";
import { backoff, retryableMethod, retryableStatus, sleep, type ResolvedRetryPolicy } from "./retry.js";
import type { TokenSource } from "./tokens.js";

/** The body of a request: text or bytes, which a retry can send again. */
export type RequestBody = string | Uint8Array | ArrayBuffer | Blob;

/** The headers of a request. */
export type HeaderMap = Headers | Readonly<Record<string, string>>;

/** A value of the query of a request; undefined leaves the parameter out. */
export type QueryValue = string | number | boolean | undefined;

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
   * Sends a call and returns its last answer, whatever its status. A call
   * that may be repeated is tried again after a network failure, 429 or 503,
   * up to the attempts of the retry policy. A call answered with 401 asks
   * the token source for a new token once, then is sent once more. Through
   * the gateway, only its own errors count for both (see envelopeError): any
   * other answer is the function's, and is returned as it is. The
   * answer to a HEAD has no body to tell the two apart, so through the
   * gateway a HEAD is tried again after a network failure alone.
   */
  async send(call: Call): Promise<Response> {
    const method = call.method.toUpperCase();
    const url = this.url(call);
    const body = call.json !== undefined ? JSON.stringify(call.json) : call.body;
    const gateway = call.gateway === true;
    const idempotencyKey = keyOf(call);
    const requestId = requestIdOf(call);
    const retryable = call.noRetry !== true && retryableMethod(method, idempotencyKey !== undefined, gateway);
    const ownAnswer = async (response: Response): Promise<boolean> =>
      !gateway || (method !== "HEAD" && (await envelopeError(response)) !== undefined);
    const source = call.anonymous === true ? undefined : this.config.tokenSource;
    const { retry } = this.config;
    const { signal } = call;
    let attempt = 1;
    let renewed = false;
    let token: string | undefined;
    for (;;) {
      signal?.throwIfAborted();
      if (source !== undefined && token === undefined) {
        token = await source.token({ signal });
      }
      const headers = this.#headers(call, token, idempotencyKey, requestId);
      let response: Response;
      try {
        response = await this.config.fetch(url, {
          method,
          headers,
          ...(retryable || !fetchRepeats() ? { body: body as BodyInit | undefined } : sentOnce(body, headers)),
          redirect: "manual",
          signal,
        });
      } catch (error) {
        if (signal?.aborted === true) {
          throw error;
        }
        if (retryable && attempt < retry.maxAttempts) {
          await sleep(backoff(retry, attempt), signal);
          attempt++;
          token = undefined;
          continue;
        }
        throw new SousNetworkError(method, url, error);
      }
      if (response.status === 401 && source !== undefined && token !== undefined && !renewed && (await ownAnswer(response))) {
        renewed = true;
        const fresh = await source.token({ signal, refused: token });
        if (fresh !== token) {
          await discard(response);
          token = fresh;
          continue;
        }
      }
      if (retryable && retryableStatus(response.status) && attempt < retry.maxAttempts && (await ownAnswer(response))) {
        const wait = parseRetryAfter(response.headers.get("retry-after")) ?? backoff(retry, attempt);
        // A wait longer than the policy allows is the caller's to decide on:
        // the answer goes back with its Retry-After.
        if (wait > retry.maxBackoffMs) {
          return response;
        }
        await discard(response);
        // The signal ends the wait at once.
        await sleep(wait, signal);
        attempt++;
        token = undefined;
        continue;
      }
      return response;
    }
  }

  /** Sends a call, and throws a SousApiError for an answer outside 2xx. */
  async request(call: Call): Promise<Response> {
    const response = await this.send(call);
    if (!response.ok) {
      throw await apiErrorOf(response);
    }
    return response;
  }

  /** Sends a call and reads its JSON answer. */
  async json<T>(call: Call): Promise<T> {
    const response = await this.request({ accept: "application/json", ...call });
    const text = await this.text(call, response);
    const value = parseJson(text);
    if (value === undefined) {
      throw new SousError(`${call.method} ${this.url(call)} answered ${response.status} with a body that is not JSON`);
    }
    return value as T;
  }

  /** Sends a call whose answer has no body of interest, such as a delete. */
  async empty(call: Call): Promise<void> {
    await discard(await this.request(call));
  }

  /** Reads the body of an answer as text. */
  text(call: Call, response: Response): Promise<string> {
    return this.#read(call, () => response.text());
  }

  /** Reads the body of an answer as bytes. */
  async bytes(call: Call, response: Response): Promise<Uint8Array> {
    return new Uint8Array(await this.#read(call, () => response.arrayBuffer()));
  }

  // A body that breaks off is a network failure, unless the call was ended.
  async #read<T>(call: Call, read: () => Promise<T>): Promise<T> {
    try {
      return await read();
    } catch (error) {
      if (call.signal?.aborted === true) {
        throw error;
      }
      throw new SousNetworkError(call.method.toUpperCase(), this.url(call), error);
    }
  }

  /** The URL of a call. */
  url(call: Call): string {
    const base = call.gateway === true ? this.config.gatewayUrl : this.config.baseUrl;
    const query = call.query instanceof URLSearchParams ? call.query : queryOf(call.query);
    const search = query.toString();
    return search === "" ? base + call.path : `${base}${call.path}?${search}`;
  }

  #headers(call: Call, token: string | undefined, idempotencyKey: string | undefined, requestId: string | undefined): Headers {
    const headers = new Headers(call.headers);
    headers.set("user-agent", this.config.userAgent);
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
}

/**
 * The error of an answer of the gateway that is the gateway's own, read from
 * a copy of its body, or undefined when the answer is the function's. The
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
  const text = await response
    .clone()
    .text()
    .catch(() => "");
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
