import { textOf } from "./bytes.js";
import { isRecord, parseJson } from "./json.js";
import type { DeterminismViolation, ErrorCode, ErrorDetail } from "./models.js";

/**
 * The code of an error: one of {@link ErrorCode}, or a code that a newer
 * server added, since v1 may add codes.
 */
export type SousErrorCode = ErrorCode | (string & {});

/** The base class of the errors this SDK throws. */
export class SousError extends Error {
  override name = "SousError";
}

/** The fields of a {@link SousApiError}. */
export interface SousApiErrorInit {
  status: number;
  code: SousErrorCode;
  message: string;
  requestId?: string | undefined;
  retryAfter?: number | undefined;
  details?: readonly ErrorDetail[] | undefined;
  violations?: readonly DeterminismViolation[] | undefined;
}

/**
 * An answer outside 2xx. Its fields come from the error envelope
 * `{"error":{code,message,request_id,details}}`. An answer that is not an
 * envelope, such as the HTML of a proxy, has the code `CS_INTERNAL`, and as
 * the message the first 512 bytes of its body, trimmed, as in the Go and Rust
 * SDKs.
 */
export class SousApiError extends SousError {
  override name = "SousApiError";
  /** The HTTP status. */
  readonly status: number;
  /** The `CS_*` code. */
  readonly code: SousErrorCode;
  /** The request id: the envelope's, or else the `X-Request-Id` of the answer. */
  readonly requestId: string | undefined;
  /**
   * How long `Retry-After` asks to wait, in milliseconds, a day at most: from
   * a number of seconds in digits alone or an HTTP date in the IMF-fixdate
   * form, and undefined for any other value.
   */
  readonly retryAfter: number | undefined;
  /** The fields at fault, for an invalid request. */
  readonly details: readonly ErrorDetail[];
  /** The call sites that break replay, for `CS_WORKFLOW_NON_DETERMINISTIC`. */
  readonly violations: readonly DeterminismViolation[];

  constructor(init: SousApiErrorInit) {
    super(init.message);
    this.status = init.status;
    this.code = init.code;
    this.requestId = init.requestId;
    this.retryAfter = init.retryAfter;
    this.details = init.details ?? [];
    this.violations = init.violations ?? [];
  }
}

/**
 * A request that got no answer: the server could not be reached, or the
 * connection broke. The error of the runtime is the cause.
 */
export class SousNetworkError extends SousError {
  override name = "SousNetworkError";
  readonly method: string;
  readonly url: string;

  constructor(method: string, url: string, cause: unknown) {
    super(`${method} ${url}: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
    this.method = method;
    this.url = url;
  }
}

/**
 * An answer larger than the client reads, 32 MiB, as in the Go SDK: the
 * call ends at the bound, without reading the rest, and is not sent again,
 * since the same request would get the same answer. The `Response` that
 * `invocations.http` returns, which its caller reads, has no such bound.
 */
export class AnswerTooLargeError extends SousError {
  override name = "AnswerTooLargeError";
  readonly method: string;
  readonly url: string;
  /** The most bytes of an answer the client reads. */
  readonly limit: number;

  constructor(method: string, url: string, limit: number) {
    super(`${method} ${url}: the answer is larger than the client reads: more than ${limit} bytes`);
    this.method = method;
    this.url = url;
    this.limit = limit;
  }
}

/**
 * A call that names the tenant, made by a client that has none. Nothing was
 * sent: `withTenant` gives the client its tenant.
 */
export class NoTenantError extends SousError {
  override name = "NoTenantError";

  constructor() {
    super("the client has no tenant: withTenant gives it one");
  }
}

/** Tikti did not exchange an API key for an access token. */
export class TokenExchangeError extends SousError {
  override name = "TokenExchangeError";
  /** The status of Tikti's answer, when there was one. */
  readonly status: number | undefined;
  /** The OAuth 2.0 `error` of Tikti's answer, such as `invalid_client`. */
  readonly reason: string | undefined;
  /** Tikti refused the key (400 or 401): it is mistyped, expired, revoked or of another Tikti. */
  readonly refused: boolean;

  constructor(message: string, status?: number, reason?: string) {
    super(message);
    this.status = status;
    this.reason = reason;
    this.refused = status === 400 || status === 401;
  }
}

// The bytes of UTF-8 of a body that is not an envelope kept as the message,
// as in the Go and Rust SDKs.
const bodyStart = 512;

/** The error of an answer whose body was already read. */
export function apiErrorFromBody(response: Response, text: string): SousApiError {
  const retryAfter = parseRetryAfter(response.headers.get("retry-after"));
  const headerRequestId = response.headers.get("x-request-id") ?? undefined;
  const envelope = parseEnvelope(text);
  if (envelope === undefined) {
    return new SousApiError({
      status: response.status,
      code: "CS_INTERNAL",
      message: startOf(text) || `${response.status} ${response.statusText}`.trim(),
      requestId: headerRequestId,
      retryAfter,
    });
  }
  return new SousApiError({
    status: response.status,
    code: envelope.code,
    message: envelope.message,
    requestId: envelope.requestId ?? headerRequestId,
    retryAfter,
    details: envelope.details,
    violations: envelope.violations,
  });
}

interface ParsedEnvelope {
  code: string;
  message: string;
  requestId: string | undefined;
  details: ErrorDetail[];
  violations: DeterminismViolation[];
}

/** The error of an envelope, or undefined when text is not one. */
export function parseEnvelope(text: string): ParsedEnvelope | undefined {
  const parsed = parseJson(text);
  if (!isRecord(parsed) || !isRecord(parsed["error"])) {
    return undefined;
  }
  const error = parsed["error"];
  const code = error["code"];
  if (typeof code !== "string" || code === "") {
    return undefined;
  }
  const message = error["message"];
  const requestId = error["request_id"];
  const details = error["details"];
  const violations = error["violations"];
  return {
    code,
    message: typeof message === "string" ? message : "",
    requestId: typeof requestId === "string" && requestId !== "" ? requestId : undefined,
    details: Array.isArray(details) ? details.filter(isDetail) : [],
    violations: Array.isArray(violations) ? violations.filter(isRecord).map((v) => v as DeterminismViolation) : [],
  };
}

// The longest wait of a Retry-After, as in the Go SDK: a longer one is a day.
const maxRetryAfterMs = 86_400_000;

/**
 * The wait `Retry-After` asks for, in milliseconds, a day at most: a whole
 * number of seconds in digits alone, or an HTTP date in the IMF-fixdate form
 * (`Sun, 06 Nov 1994 08:49:37 GMT`). Any other value is as no header, and so
 * are a wait of 0 and a date that has passed: the call then waits the backoff
 * of its policy.
 */
export function parseRetryAfter(value: string | null, now: number = Date.now()): number | undefined {
  if (value === null) {
    return undefined;
  }
  const wait = /^[0-9]+$/.test(value) ? Number(value) * 1000 : imfFixdate(value) - now;
  return wait > 0 ? Math.min(wait, maxRetryAfterMs) : undefined;
}

const weekdays = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const imfFixdatePattern = new RegExp(`^(${weekdays.join("|")}), ([0-9]{2}) (${months.join("|")}) ([0-9]{4}) ([0-9]{2}):([0-9]{2}):([0-9]{2}) GMT$`);

/**
 * The time of an HTTP date in the IMF-fixdate form of RFC 9110, or NaN for
 * any other text: a date of another form, or one that does not exist, such
 * as 31 Feb, 24:00:00 or a weekday that is not the date's.
 */
function imfFixdate(value: string): number {
  const fields = imfFixdatePattern.exec(value);
  if (fields === null) {
    return Number.NaN;
  }
  const [weekday = "", day, month = "", year, hour, minute, second] = fields.slice(1);
  const date = new Date(0);
  // setUTCFullYear, since Date.UTC takes a year below 100 for one of the 1900s.
  date.setUTCFullYear(Number(year), months.indexOf(month), Number(day));
  date.setUTCHours(Number(hour), Number(minute), Number(second));
  // A field out of its range moves the date to another one.
  const exists =
    date.getUTCDate() === Number(day) &&
    date.getUTCMonth() === months.indexOf(month) &&
    date.getUTCHours() === Number(hour) &&
    date.getUTCMinutes() === Number(minute) &&
    date.getUTCSeconds() === Number(second) &&
    weekdays[date.getUTCDay()] === weekday;
  return exists ? date.getTime() : Number.NaN;
}

/**
 * The start of a body that is not an envelope, for a message, as the Go and
 * Rust SDKs take it: its first bodyStart bytes of UTF-8, cut at the start of
 * a character, so that none is cut in half, then trimmed. The spaces before
 * the text count within the bytes.
 */
function startOf(text: string): string {
  // A unit of UTF-16 is one byte of UTF-8 at least: the units up to
  // bodyStart hold the bytes up to it, and the byte after the cut.
  const bytes = new TextEncoder().encode(text.slice(0, bodyStart + 1));
  let end = Math.min(bytes.length, bodyStart);
  // A byte 10xxxxxx goes on with the character before it.
  while (end > 0 && end < bytes.length && ((bytes[end] ?? 0) & 0xc0) === 0x80) {
    end--;
  }
  return textOf(bytes.subarray(0, end)).trim();
}

function isDetail(value: unknown): value is ErrorDetail {
  return isRecord(value) && typeof value["field"] === "string" && typeof value["message"] === "string";
}
