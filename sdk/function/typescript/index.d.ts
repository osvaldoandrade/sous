// Types of the cs-js runtime of Sous: the handler, its event and context,
// and the global `cs` object. `cs fn init` writes this file next to a new
// function; with `// @ts-check` at the top of function.js, an editor checks
// the calls. The npm package @osvaldoandrade/sous-function ships the same
// file. The source is internal/runtime/types/cs.d.ts, and a test there fails
// when the runtime gives a function something this file does not declare,
// or the other way round.

/** The keys of ctx.trigger.source of a call of the API. A call queued with
 * mode "async" also has attempt, the number of the attempt from 1, and from
 * the second attempt on retry_of, the activation of the first. */
interface CsApiSource {
  /** The path of the request to the control plane. */
  path: string;
  /** "sync" or "async". */
  mode: string;
  attempt?: number;
  retry_of?: string;
}

/** The keys of ctx.trigger.source of a request to the HTTP gateway. */
interface CsHttpSource {
  path: string;
  /** The traceparent header of the request, or "". */
  traceparent: string;
  /** The activation of the function that sent the request, when one did. */
  parent_activation_id?: string;
}

/** The keys of ctx.trigger.source of a tick of a schedule. */
interface CsScheduleSource {
  schedule_name: string;
  tick_id: string;
  /** The number of the attempt, from 1. */
  attempt?: number;
  /** From the second attempt on, the activation of the first. */
  retry_of?: string;
}

/** The keys of ctx.trigger.source of a message of a subscription. */
interface CsSubscriptionSource {
  binding: string;
  topic: string;
  envelope_id: string;
  /** How many times codeQ delivered the message. */
  delivery: number;
  /** The number of the attempt, from 1. */
  attempt?: number;
  /** From the second attempt on, the activation of the first. */
  retry_of?: string;
}

/** The keys of ctx.trigger.source of a function that another called with
 * cs.invoke. */
interface CsInvokeSource {
  /** The activation of the function that called. */
  parent_activation_id: string;
  /** The first activation of the chain of calls, when the caller knows it. */
  root_activation_id?: string;
  /** How many calls of cs.invoke lead from the root to this one. */
  depth: number;
}

/** The keys of ctx.trigger.source of a task of a Cadence activity, and the
 * activity in its event. */
interface CsCadenceSource {
  domain: string;
  tasklist: string;
  workflowId: string;
  runId: string;
  activityId: string;
  activityType: string;
  workflowType: string;
  attempt: number;
  /** true in a local activity of a workflow, which the poller runs in the
   * decision task that asks for it; left out in a task of Cadence. */
  local?: boolean;
}

/** The source of each type of trigger, by its type, as the host contract
 * gives them (spec/cs.host.v1.json, triggers). */
interface CsTriggerSources {
  api: CsApiSource;
  http: CsHttpSource;
  schedule: CsScheduleSource;
  subscription: CsSubscriptionSource;
  invoke: CsInvokeSource;
  cadence: CsCadenceSource;
}

/** The event of a request to the HTTP gateway: the request in the shape of
 * an HTTP API payload, version 2.0. */
interface CsHttpEvent {
  version: "2.0";
  routeKey: "$default";
  rawPath: string;
  rawQueryString: string;
  /** The headers of the request, without Authorization. */
  headers: Record<string, string>;
  requestContext: { http: { method: string; path: string } };
  /** The body, always base64: Uint8Array.fromBase64(event.body). */
  body: string;
  isBase64Encoded: true;
}

/** The input of a Cadence activity, not decoded: raw_base64 holds the bytes
 * Cadence delivered. */
interface CsCadenceInput {
  raw_base64: string;
  codec: string;
  content_type: string;
}

/** The event of a task of a Cadence activity. */
interface CsCadenceEvent {
  type: "cadence.activity";
  cadence: CsCadenceSource;
  input: CsCadenceInput;
}

/** The event of each type of trigger, by its type. */
interface CsEvents {
  /** The event field of the request, any JSON value. */
  api: unknown;
  http: CsHttpEvent;
  /** The payload of the schedule, the same on every tick. */
  schedule: unknown;
  /** The message, decoded from JSON, or a string when it is not JSON. */
  subscription: unknown;
  /** The event of the call of cs.invoke; null when it has none. */
  invoke: unknown;
  cadence: CsCadenceEvent;
}

/** What started an invocation: its type, "invoke" for a function that
 * another called with cs.invoke, and the source of that type. Checking
 * ctx.trigger.type narrows the source. */
type CsTrigger = { [T in keyof CsTriggerSources]: { type: T; source: CsTriggerSources[T] } }[keyof CsTriggerSources];

/** The second argument of the handler. */
interface CsContext {
  activation_id: string;
  /** When the invocation must end, in Unix milliseconds. */
  deadline_ms: number;
  tenant: string;
  namespace: string;
  function: string;
  /** The alias or version the caller named. */
  ref: { alias: string; version: number };
  trigger: CsTrigger;
  /** Who invoked the function. A function that another called with
   * cs.invoke is invoked as that function: sub "function:<namespace>/<name>",
   * no roles. */
  principal: { sub: string; roles: string[] };
}

/** An HTTP answer. `body` is text; set isBase64Encoded for bytes. */
interface CsResponse {
  statusCode?: number;
  headers?: Record<string, string>;
  body?: string;
  isBase64Encoded?: boolean;
}

/**
 * What a function called with cs.invoke answered, under the response rule:
 * its status, headers and body, and the activation that ran it. json() and
 * text() are not fields: the object encodes, and answers, as a CsResponse.
 */
interface CsInvokeResult {
  activationId: string;
  statusCode: number;
  headers: Record<string, string>;
  /** base64 when isBase64Encoded. */
  body: string;
  isBase64Encoded: boolean;
  /** The body decoded from JSON; null when there is none. Throws
   * CS_VALIDATION_FAILED when it is not JSON. */
  json(): unknown;
  /** The body as text, decoded from base64 when it is. */
  text(): string;
}

/**
 * The default export of function.js. An object it returns whose statusCode
 * is a number is read as a CsResponse (other fields are dropped, and `body`
 * must be a string); undefined and null answer 200 with no body; any other
 * value, such as { ok: true }, is sent as JSON with status 200 and
 * content-type application/json. E is the event, such as CsHttpEvent or
 * CsEvents["schedule"] for a function only that trigger starts.
 */
type CsHandler<E = any> = (event: E, ctx: CsContext) => unknown | Promise<unknown>;

/** The options of a CsError. */
interface CsErrorOptions {
  /** Whether running the work again may succeed. Queued work never runs
   * again after false, and runs again after true while its retry policy has
   * attempts left; left out, the policy decides. */
  retryable?: boolean;
  /** What led to the error, as for Error. */
  cause?: unknown;
}

/**
 * A failure with a code. A function throws one to fail with a code of its
 * own: `throw new CsError("ORDER_MISSING", "no such order", { retryable:
 * false })` fails the invocation as an Exception whose error carries the code
 * and retryable. A code is a letter and up to 63 letters, digits, "_", "." or
 * "-"; codes that start with CS_ are the platform's, and the constructor
 * throws CS_VALIDATION_FAILED for one, as for a retryable that is not a
 * boolean.
 *
 * A host call that fails throws a CsError too, with the code of the platform
 * (CS_...), retryable as the host contract says of the code, and the message
 * "CODE: what happened".
 */
declare class CsError extends Error {
  constructor(code: string, message?: string, options?: CsErrorOptions);
  /** The code the function chose, or the platform's for a host call. */
  readonly code: string;
  /** Whether running the work again may succeed; absent when not said. */
  readonly retryable?: boolean;
}

/** The class CsError. */
type CsErrorConstructor = typeof CsError;

// Base64 and UTF-8, under the names browsers, Node, Deno and Bun give them,
// and with the behaviour their standards define, so that code that uses them
// runs there unchanged. They are declared as TypeScript's lib "dom" declares
// them, and add to it when it is there.

/** Decodes base64 into a string of bytes, each a character from U+0000 to
 * U+00FF; throws an InvalidCharacterError for what is not base64. */
declare function atob(data: string): string;
/** Encodes a string of bytes, each a character from U+0000 to U+00FF, as
 * base64; throws an InvalidCharacterError for another character. */
declare function btoa(data: string): string;

/** Encodes text as UTF-8. */
interface TextEncoder {
  /** "utf-8". */
  readonly encoding: string;
  /** The UTF-8 bytes of input; a lone surrogate is U+FFFD. */
  encode(input?: string): Uint8Array;
}
declare var TextEncoder: {
  prototype: TextEncoder;
  new (): TextEncoder;
};

interface TextDecoderOptions {
  /** Throw a TypeError for bytes that are not UTF-8, instead of writing
   * U+FFFD for them. */
  fatal?: boolean;
  /** Keep the byte order mark at the start. */
  ignoreBOM?: boolean;
}

interface TextDecodeOptions {
  /** More of the stream follows: a sequence cut at the end waits for the
   * next call. */
  stream?: boolean;
}

/** Decodes UTF-8 into text. Only UTF-8: another label throws a RangeError. */
interface TextDecoder {
  /** "utf-8". */
  readonly encoding: string;
  readonly fatal: boolean;
  readonly ignoreBOM: boolean;
  decode(input?: ArrayBuffer | ArrayBufferView, options?: TextDecodeOptions): string;
}
declare var TextDecoder: {
  prototype: TextDecoder;
  new (label?: string, options?: TextDecoderOptions): TextDecoder;
};

/** The base64 of ECMAScript (Uint8Array to and from base64). */
interface Uint8Array<TArrayBuffer extends ArrayBufferLike = ArrayBufferLike> {
  /** The bytes as base64; alphabet "base64url" uses - and _, and omitPadding
   * leaves the padding out. */
  toBase64(options?: { alphabet?: "base64" | "base64url"; omitPadding?: boolean }): string;
}

interface Uint8ArrayConstructor {
  /** The bytes of base64 text; ASCII whitespace is skipped. lastChunkHandling
   * "loose" (the default) takes a last chunk without its padding, "strict"
   * only with it, "stop-before-partial" leaves it out. Throws a SyntaxError
   * for what is not base64. */
  fromBase64(
    string: string,
    options?: { alphabet?: "base64" | "base64url"; lastChunkHandling?: "loose" | "strict" | "stop-before-partial" }
  ): Uint8Array<ArrayBuffer>;
}

/** What cs.http.fetch answers. */
interface CsFetchResponse {
  status: number;
  /** Whether status is from 200 to 299. */
  ok: boolean;
  /** Header names in lower case. */
  headers: Record<string, string>;
  /** The body, base64 encoded. */
  body: string;
  isBase64Encoded: true;
  /** The body as UTF-8 text, without a byte order mark. */
  text(): string;
  /** The body parsed as JSON; throws a SyntaxError when it is not JSON. */
  json(): any;
  /** The bytes of the body. */
  bytes(): Uint8Array<ArrayBuffer>;
  arrayBuffer(): ArrayBuffer;
}

/** A run of a workflow: the one runId names, or, without it, the open run of
 * workflowId, or else its last one. */
interface CsWorkflowRef {
  domain: string;
  workflowId: string;
  runId?: string;
}

/** A run a start started. */
interface CsWorkflowRun {
  workflowId: string;
  runId: string;
}

/** How Cadence starts a run again after it failed or timed out, as the retry
 * policy of an activity of cs.workflow.scheduleActivity. */
interface CsWorkflowRetryPolicy {
  initialIntervalSeconds?: number;
  backoffCoefficient?: number;
  maximumIntervalSeconds?: number;
  maximumAttempts?: number;
  nonRetriableErrorReasons?: string[];
  expirationIntervalSeconds?: number;
}

/** A start of a run of a workflow. */
interface CsWorkflowStart {
  domain: string;
  workflowId: string;
  workflowType: string;
  /** Where the decisions of the run go, for a worker of the workflow. */
  taskList: string;
  /** Sent as its JSON; null or left out sends none. */
  input?: unknown;
  /** How long the run may take. */
  executionStartToCloseTimeoutSeconds: number;
  /** How long a decision task may take; 10 when left out. */
  taskStartToCloseTimeoutSeconds?: number;
  /** Whether an ID an earlier run used may start another; Cadence applies
   * AllowDuplicateFailedOnly when left out. */
  workflowIdReusePolicy?: "AllowDuplicateFailedOnly" | "AllowDuplicate" | "RejectDuplicate" | "TerminateIfRunning";
  retryPolicy?: CsWorkflowRetryPolicy;
  /** A cron expression: Cadence starts a run at every time it names. */
  cronSchedule?: string;
  /** Values Cadence keeps with the run, which describeWorkflow shows. */
  memo?: Record<string, unknown>;
  /** The search attributes the run starts with, by name, each sent as its
   * JSON. Cadence takes the names its cluster has registered, each with a
   * value of the type of the attribute; another throws
   * CS_VALIDATION_FAILED. */
  searchAttributes?: Record<string, unknown>;
}

/** What Cadence knows of a run. Times are Unix milliseconds. */
interface CsWorkflowDescription {
  workflowId: string;
  runId: string;
  workflowType: string;
  taskList: string;
  status: "OPEN" | "CLOSED";
  /** How a closed run ended; null while it is open. */
  closeStatus: "COMPLETED" | "FAILED" | "CANCELED" | "TERMINATED" | "CONTINUED_AS_NEW" | "TIMED_OUT" | null;
  startTimeMs: number;
  closeTimeMs: number | null;
  memo: Record<string, unknown>;
  /** The search attributes of the run: those of its start, with what its
   * workflow set since. */
  searchAttributes: Record<string, unknown>;
}

declare namespace cs {
  /**
   * Calls a function of the tenant and waits for its answer. ref is
   * "function", "namespace/function", and "@alias" or "@version" after it
   * (the latest version without); the function must be one of the
   * manifest's capabilities.invoke.functions, or the call throws
   * CS_RUNTIME_CAPABILITY_DENIED. It runs as an activation of its own, a
   * child of this one, until the earlier of this function's deadline, its
   * own timeout and timeoutMs. Throws CS_INVOKE_FAILED when it failed, with
   * its code when it chose one, CS_RUNTIME_TIMEOUT when it ran out of time,
   * CS_NOT_FOUND, CS_INVOKE_DEPTH_EXCEEDED, and CS_CONCURRENCY_LIMIT or
   * CS_TENANT_INFLIGHT_LIMIT when there is no room for it now.
   */
  function invoke(ref: string, event?: unknown, options?: { timeoutMs?: number }): CsInvokeResult;

  /** The global CsError. */
  const CsError: CsErrorConstructor;

  /** Lines of the activation's log, read with `cs fn logs`: "[level]
   * message", the values joined by a space, each a string as it is and any
   * other value as JSON. An Error, wherever it is in a value, is written as
   * its name, message and stack, with its own fields and its cause. */
  namespace log {
    function info(...values: unknown[]): void;
    function warn(...values: unknown[]): void;
    function error(...values: unknown[]): void;
  }

  /**
   * The tenant's key-value store. A key must start with one of the
   * manifest's capabilities.kv.prefixes, and the operation must be in
   * capabilities.kv.ops; otherwise the call throws CS_RUNTIME_CAPABILITY_DENIED.
   */
  namespace kv {
    /** The value, decoded from JSON when it is JSON, or null. */
    function get(key: string): unknown;
    /** Stores the value as JSON; ttlSeconds makes it expire. */
    function set(key: string, value: unknown, options?: { ttlSeconds?: number }): void;
    function del(key: string): void;
    /**
     * Adds by, a whole number (1 when left out), to the integer under the
     * key, 0 when it has none, and returns the sum, atomically: increments
     * at once all count. ttlSeconds is how long a key it creates lives; a
     * key that has a value keeps its expiry. Throws CS_VALIDATION_FAILED when
     * the value is not an integer or the sum passes 2^53-1 either way, and
     * CS_STORAGE_CAS_FAILED when the key kept changing; calling again may
     * succeed. Needs the op "incr".
     */
    function incr(key: string, by?: number, options?: { ttlSeconds?: number }): number;
    /**
     * Stores the value as JSON only where the key has no value (ifAbsent) or
     * holds a value equal to equals, compared as JSON, and returns whether it
     * did, atomically. ttlSeconds makes what it stores expire. Needs the op
     * "setIf".
     */
    function setIf(
      key: string,
      value: unknown,
      condition: { ifAbsent: true; ttlSeconds?: number } | { equals: unknown; ttlSeconds?: number }
    ): boolean;
  }

  /**
   * Publishes to a codeQ topic of the tenant. The topic must match one of
   * capabilities.codeq.publishTopics; topics under "cs." are the platform's.
   */
  namespace codeq {
    function publish(topic: string, payload?: unknown): void;
  }

  /**
   * Calls a host in capabilities.http.allowHosts (and in the tenant's egress
   * policy). Private addresses are refused, also after a redirect. The body
   * is a string, bytes (an ArrayBuffer or a view of one), or any other value,
   * sent as JSON with content-type application/json unless headers names a
   * content-type.
   */
  namespace http {
    function fetch(
      url: string,
      options?: { method?: string; headers?: Record<string, string>; body?: unknown; timeoutMs?: number }
    ): CsFetchResponse;
  }

  /**
   * Cadence: the heartbeats of the activity the invocation runs, and the
   * workflows of the domains the manifest lists in
   * capabilities.cadence.domains, which must be domains of the tenant. A
   * call to another domain throws CS_RUNTIME_CAPABILITY_DENIED; one Cadence
   * cannot serve throws CS_CADENCE_UNAVAILABLE, which calling again may
   * cure; a domain, workflow or run Cadence does not have, or a run that
   * closed already for a signal, a cancellation or a termination, throws
   * CS_NOT_FOUND.
   */
  namespace cadence {
    /** Records details, as JSON, as the progress of the activity. Throws
     * CS_CADENCE_CANCELED once the workflow asked to cancel the activity,
     * and CS_CADENCE_HEARTBEAT_FAILED when Cadence cannot be told. Only
     * when the trigger is "cadence". Does nothing in a local activity. */
    function heartbeat(details?: unknown): void;
    /** Starts a run of a workflow and returns it. Throws CS_ALREADY_EXISTS
     * when an open run holds the workflow ID, or workflowIdReusePolicy
     * refuses it. */
    function startWorkflow(start: CsWorkflowStart): CsWorkflowRun;
    /** Sends a signal to the run runId names, or to the open run of
     * workflowId. */
    function signalWorkflow(signal: CsWorkflowRef & { signalName: string; input?: unknown }): void;
    /** Sends a signal to the open run of workflowId, which it starts first
     * when the ID has none, and returns the run the signal went to. */
    function signalWithStartWorkflow(start: CsWorkflowStart & { signalName: string; signalInput?: unknown }): CsWorkflowRun;
    /** Asks a run a query and returns what the workflow answered, decoded
     * from JSON, or null. Throws CS_CADENCE_QUERY_FAILED when the workflow
     * answered with a failure. */
    function queryWorkflow(query: CsWorkflowRef & { queryType: string; args?: unknown }): unknown;
    /** Asks a run to cancel itself; asking twice is no failure. */
    function cancelWorkflow(cancel: CsWorkflowRef & { cause?: string }): void;
    /** Ends a run at once. */
    function terminateWorkflow(terminate: CsWorkflowRef & { reason?: string; details?: unknown }): void;
    /** What Cadence knows of a run. */
    function describeWorkflow(run: CsWorkflowRef): CsWorkflowDescription;
    /** Waits until a run closes, timeoutMs at the most and never past half a
     * second before this function's deadline, and returns what it completed
     * with, decoded from JSON, or null. Throws CS_CADENCE_WORKFLOW_FAILED
     * when it failed, timed out, was canceled or was terminated, and
     * CS_RUNTIME_TIMEOUT when it is still open as the wait ends. */
    function workflowResult(run: CsWorkflowRef & { timeoutMs?: number }): unknown;
    /** Throws in an activity: it is cs.workflow.scheduleActivity, which
     * only a workflow function (manifest cadence.kind "workflow") has. */
    function scheduleActivity(...args: unknown[]): never;
  }

  /** The secrets the version's configuration names (config.secrets),
   * fetched from the secrets provider when the invocation starts. */
  namespace env {
    /** The value of a secret, or null. */
    function get(name: string): string | null;
    /** The names of the secrets, sorted. */
    function list(): string[];
  }
}
