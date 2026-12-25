import { SousError, SousNetworkError, TokenExchangeError, apiErrorFromBody } from "./errors.js";
import { isRecord, parseJson } from "./json.js";
import { httpUrl, isHttpUrl, trimBaseUrl } from "./urls.js";
import { userAgentOf } from "./version.js";

/** What a call asks of a {@link TokenSource}. */
export interface TokenRequest {
  /** Ends the wait for a token. */
  readonly signal?: AbortSignal | undefined;
  /**
   * The token that the server just answered with 401. The source gives
   * another one if it can; one that has no other gives the same token back,
   * and the call fails with the 401.
   */
  readonly refused?: string | undefined;
}

/** Where the bearer token of a call comes from. */
export interface TokenSource {
  /** The token for a call, or "" to send none: the call then carries no Authorization. */
  token(request?: TokenRequest): Promise<string>;
}

/** A fixed token. */
export class StaticTokenSource implements TokenSource {
  readonly #token: string;

  constructor(token: string) {
    const trimmed = token.trim();
    if (trimmed === "") {
      throw new TypeError("a static token cannot be empty");
    }
    this.#token = trimmed;
  }

  token(): Promise<string> {
    return Promise.resolve(this.#token);
  }
}

/** The options of an {@link ApiKeyTokenSource}. */
export interface ApiKeyTokenSourceOptions {
  /** A Tikti API key of the tenant. */
  apiKey: string;
  /** Where Tikti exchanges the key, such as `https://tikti.example.com/v1/oauth2/token`. */
  tokenUrl?: string | URL;
  /**
   * The control plane, whose `GET /v1/auth/provider` names the token URL.
   * Read once, at the first exchange, when `tokenUrl` is not given.
   */
  baseUrl?: string | URL;
  /** The fetch of the exchanges. Default: the global fetch. */
  fetch?: typeof fetch;
  /**
   * How long before it expires a token is replaced, in milliseconds, half of
   * the token's lifetime at most. Without it, or with 0, a fifth of the
   * lifetime, a minute at most, as in the Go SDK.
   */
  renewBeforeMs?: number;
  /**
   * The clock, in milliseconds since the epoch, which the expiry of the
   * tokens is on. Default `Date.now`.
   */
  now?: () => number;
  /**
   * A product name put before `sous-ts/<version>` in the User-Agent of the
   * requests of the source, as the option of the client of that name does.
   */
  userAgent?: string | undefined;
}

/** An access token, and when it expires. */
export interface AccessToken {
  /** The bearer token. */
  readonly token: string;
  /**
   * When the token expires: the `expires_in` of its exchange, counted from
   * the start of the exchange on the clock of the source.
   */
  readonly expiresAt: Date;
}

// Bounds an exchange, which every waiting call shares.
const exchangeTimeoutMs = 15_000;
// Spaces the attempts to renew a token that is still valid.
const renewalPauseMs = 10_000;
// The longest time before its expiry that a token is renewed by default, as
// in the Go SDK.
const maxRenewBeforeMs = 60_000;
// The longest lifetime of a token, as in the Go SDK. With it, the expiry of
// a token is a date whatever its expires_in says.
const maxLifetimeSeconds = 366 * 86_400;
// The most bytes read of an answer of the token URL or of GET
// /v1/auth/provider, as in the Go SDK: such an answer is small.
const maxAnswerBytes = 64 * 1024;

// A token as the source keeps it. One is never changed: a renewal that
// failed puts a copy in its place.
interface CachedToken {
  readonly token: string;
  readonly renewAt: number;
  readonly expiresAt: number;
}

/**
 * Exchanges a Tikti API key for access tokens (OAuth 2.0
 * client_credentials), caches them, and renews them shortly before they
 * expire. Callers that need a token at once share one exchange and wait for
 * it, also while the token it renews is still valid, as in the Go and Rust
 * SDKs. A renewal that fails gives them the token while it is valid, and the
 * next renewal waits ten seconds.
 */
export class ApiKeyTokenSource implements TokenSource {
  readonly #apiKey: string;
  readonly #fetch: typeof fetch;
  readonly #renewBeforeMs: number;
  readonly #now: () => number;
  readonly #userAgent: string;
  readonly #baseUrl: string | undefined;
  #tokenUrl: Promise<string> | undefined;
  #cached: CachedToken | undefined;
  #pending: Promise<CachedToken> | undefined;

  constructor(options: ApiKeyTokenSourceOptions) {
    const apiKey = options.apiKey.trim();
    if (apiKey === "") {
      throw new TypeError("the API key cannot be empty");
    }
    if (options.tokenUrl === undefined && options.baseUrl === undefined) {
      throw new TypeError("an API key needs the tokenUrl where Tikti exchanges it, or the baseUrl of the control plane that names it");
    }
    this.#apiKey = apiKey;
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.#renewBeforeMs = options.renewBeforeMs ?? 0;
    this.#now = options.now ?? Date.now;
    this.#userAgent = userAgentOf(options.userAgent);
    if (options.tokenUrl !== undefined) {
      this.#tokenUrl = Promise.resolve(httpUrl(String(options.tokenUrl), "tokenUrl"));
    } else if (options.baseUrl !== undefined) {
      this.#baseUrl = trimBaseUrl(String(options.baseUrl), "baseUrl");
    }
  }

  async token(request: TokenRequest = {}): Promise<string> {
    return (await this.#current(request)).token;
  }

  /**
   * The token that `token` gives, with when it expires, for a caller that
   * stores the token or shows how long it lasts.
   */
  async accessToken(request: TokenRequest = {}): Promise<AccessToken> {
    const { token, expiresAt } = await this.#current(request);
    return { token, expiresAt: new Date(expiresAt) };
  }

  /** The token for a call, as the source keeps it. */
  #current(request: TokenRequest): Promise<CachedToken> {
    const now = this.#now();
    const cached = this.#cached;
    if (request.refused !== undefined) {
      // A token that another call already renewed is worth a try.
      if (cached !== undefined && cached.token !== request.refused && now < cached.expiresAt) {
        return Promise.resolve(cached);
      }
      if (cached?.token === request.refused) {
        this.#cached = undefined;
      }
      return untilAborted(this.#exchange(), request.signal);
    }
    if (cached !== undefined && now < cached.renewAt && now < cached.expiresAt) {
      return Promise.resolve(cached);
    }
    // The caller of a token that is due to be renewed waits for the renewal,
    // as one without a token waits for the exchange, which they all share.
    return untilAborted(this.#renewal(), request.signal);
  }

  /**
   * A new token, from the exchange that every caller shares. A renewal that
   * fails while the token it replaces is still valid gives that token: the
   * failure put off the next renewal (see #issue).
   */
  async #renewal(): Promise<CachedToken> {
    try {
      return await this.#exchange();
    } catch (error) {
      const cached = this.#cached;
      if (cached !== undefined && this.#now() < cached.expiresAt) {
        return cached;
      }
      throw error;
    }
  }

  #exchange(): Promise<CachedToken> {
    if (this.#pending === undefined) {
      const pending = this.#issue().finally(() => {
        this.#pending = undefined;
      });
      // The calls that wait for it may give up; its failure is theirs.
      pending.catch(() => undefined);
      this.#pending = pending;
    }
    return this.#pending;
  }

  async #issue(): Promise<CachedToken> {
    const started = this.#now();
    try {
      const tokenUrl = await this.#resolveTokenUrl();
      const { token, lifetimeMs } = await this.#request(tokenUrl);
      // A token is used for half its lifetime at least, as in the Go SDK, so
      // that a renewBeforeMs longer than the lifetime does not exchange the
      // key for every call.
      const ahead =
        this.#renewBeforeMs > 0 ? Math.min(this.#renewBeforeMs, lifetimeMs / 2) : Math.min(lifetimeMs / 5, maxRenewBeforeMs);
      const issued = { token, expiresAt: started + lifetimeMs, renewAt: started + lifetimeMs - ahead };
      this.#cached = issued;
      return issued;
    } catch (error) {
      if (this.#cached !== undefined) {
        this.#cached = { ...this.#cached, renewAt: this.#now() + renewalPauseMs };
      }
      throw error;
    }
  }

  #resolveTokenUrl(): Promise<string> {
    if (this.#tokenUrl === undefined) {
      const discovery = this.#discover();
      // A failed discovery is tried again by the next exchange.
      discovery.catch(() => {
        this.#tokenUrl = undefined;
      });
      this.#tokenUrl = discovery;
    }
    return this.#tokenUrl;
  }

  async #discover(): Promise<string> {
    const url = `${this.#baseUrl ?? ""}/v1/auth/provider`;
    let response: Response;
    try {
      response = await this.#fetch(url, {
        headers: { accept: "application/json", "user-agent": this.#userAgent },
        redirect: "manual",
        signal: AbortSignal.timeout(exchangeTimeoutMs),
      });
    } catch (error) {
      throw new SousNetworkError("GET", url, error);
    }
    const text = await boundedText(response);
    if (text === undefined) {
      throw new SousError(`GET ${url} answered with more than ${maxAnswerBytes} bytes`);
    }
    if (!response.ok) {
      throw apiErrorFromBody(response, text);
    }
    const info = parseJson(text);
    if (info === undefined) {
      throw new SousError(`GET ${url} answered ${response.status} with a body that is not JSON`);
    }
    const tokenUrl = isRecord(info) ? info["token_url"] : undefined;
    if (typeof tokenUrl !== "string" || !isHttpUrl(tokenUrl)) {
      throw new TokenExchangeError(`the control plane at ${this.#baseUrl ?? ""} did not say where to exchange an API key; pass tokenUrl`);
    }
    return tokenUrl;
  }

  async #request(tokenUrl: string): Promise<{ token: string; lifetimeMs: number }> {
    const form = new URLSearchParams({ grant_type: "client_credentials", client_secret: this.#apiKey });
    let response: Response;
    try {
      response = await this.#fetch(tokenUrl, {
        method: "POST",
        headers: { "content-type": "application/x-www-form-urlencoded", accept: "application/json", "user-agent": this.#userAgent },
        body: form.toString(),
        // The key goes only where it was meant to go.
        redirect: "manual",
        signal: AbortSignal.timeout(exchangeTimeoutMs),
      });
    } catch (error) {
      throw new SousNetworkError("POST", tokenUrl, error);
    }
    const text = await boundedText(response);
    if (text === undefined) {
      throw new TokenExchangeError(`Tikti answered a token request with more than ${maxAnswerBytes} bytes`, response.status);
    }
    const parsed = parseJson(text);
    const fields = isRecord(parsed) ? parsed : {};
    const reason = typeof fields["error"] === "string" ? fields["error"] : undefined;
    if (response.status === 400 || response.status === 401) {
      throw new TokenExchangeError(`Tikti refused the API key${reason === undefined ? "" : `: ${reason}`}`, response.status, reason);
    }
    if (response.status !== 200) {
      throw new TokenExchangeError(`Tikti answered ${response.status} to a token request`, response.status, reason);
    }
    const token = fields["access_token"];
    const expiresIn = fields["expires_in"];
    if (typeof token !== "string" || token === "" || typeof expiresIn !== "number" || !(expiresIn > 0)) {
      throw new TokenExchangeError("Tikti answered a token request without a token", response.status);
    }
    return { token, lifetimeMs: Math.min(expiresIn, maxLifetimeSeconds) * 1000 };
  }
}

/**
 * The body of an answer as text, or undefined when it holds more than
 * maxAnswerBytes: the rest is not read. A body that breaks off reads as what
 * came of it.
 */
async function boundedText(response: Response): Promise<string | undefined> {
  const reader = response.body?.getReader();
  if (reader === undefined) {
    return "";
  }
  const decoder = new TextDecoder();
  let text = "";
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        return text + decoder.decode();
      }
      size += value.byteLength;
      if (size > maxAnswerBytes) {
        await reader.cancel().catch(() => undefined);
        return undefined;
      }
      text += decoder.decode(value, { stream: true });
    }
  } catch {
    return text;
  }
}

/** Waits for promise, or rejects with the reason of signal when it aborts first. */
function untilAborted<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (signal === undefined) {
    return promise;
  }
  if (signal.aborted) {
    return Promise.reject(signal.reason);
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}
