// Types of the cs-js runtime of Sous: the handler, its event and context,
// and the global `cs` object. `cs fn init` writes this file next to a new
// function; with `// @ts-check` at the top of function.js, an editor checks
// the calls. The source is internal/runtime/types/cs.d.ts, and a test there
// fails when the runtime gives a function something this file does not
// declare, or the other way round.

/** What started an invocation. */
interface CsTrigger {
  /** "api", "http", "schedule", "subscription", "cadence", or "invoke" for a
   * function that another called with cs.invoke. */
  type: string;
  /** Details of the trigger, such as the schedule and its tick, the topic
   * of a subscription, or the attempt of work that is retried. */
  source: Record<string, unknown>;
}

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
 * content-type application/json.
 */
type CsHandler = (event: any, ctx: CsContext) => unknown | Promise<unknown>;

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

  /** Lines of the activation's log, read with `cs fn logs`: "[level] value",
   * a string as it is and any other value as JSON. */
  namespace log {
    function info(value: unknown): void;
    function warn(value: unknown): void;
    function error(value: unknown): void;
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
   * policy). Private addresses are refused, also after a redirect.
   */
  namespace http {
    function fetch(
      url: string,
      options?: { method?: string; headers?: Record<string, string>; body?: string; timeoutMs?: number }
    ): {
      status: number;
      /** Header names in lower case. */
      headers: Record<string, string>;
      /** The body, base64 encoded. */
      body: string;
      isBase64Encoded: true;
    };
  }

  /** Only for functions bound as Cadence activities. */
  namespace cadence {
    /** Records details, as JSON, as the progress of the activity. Throws
     * CS_CADENCE_CANCELED once the workflow asked to cancel the activity,
     * and CS_CADENCE_HEARTBEAT_FAILED when Cadence cannot be told. Only
     * when the trigger is "cadence". */
    function heartbeat(details?: unknown): void;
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
