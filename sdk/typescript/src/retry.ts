/**
 * When a call is tried again. A call is retried only when repeating it cannot
 * do the work twice: one that carries an Idempotency-Key, a GET, PUT or
 * DELETE of the control plane, or a GET or HEAD through the gateway. It is
 * retried after an attempt that got no complete answer, none at all or one
 * whose body broke off while the SDK read it, and after 429 or 503, never
 * after 500 or 504. Through the gateway a HEAD is retried after a network
 * failure alone: its answer has no body, so no error envelope tells the
 * gateway's own 429 or 503 from the function's.
 */
export interface RetryPolicy {
  /**
   * The attempts in all, the first one included. 1 turns retries off. Default
   * 3, which 0 also gives, as in the Go SDK.
   */
  maxAttempts?: number;
  /** The first wait of the exponential backoff, in milliseconds. Default 200. */
  initialBackoffMs?: number;
  /**
   * The longest wait between two attempts, in milliseconds. Default 30000,
   * as in the Go SDK. An answer whose Retry-After asks for a longer wait is
   * returned to the caller, its error with its retryAfter, instead of being
   * waited for.
   */
  maxBackoffMs?: number;
}

/** A policy with every field set. */
export type ResolvedRetryPolicy = Readonly<Required<RetryPolicy>>;

export const defaultRetryPolicy: ResolvedRetryPolicy = Object.freeze({
  maxAttempts: 3,
  initialBackoffMs: 200,
  maxBackoffMs: 30_000,
});

export function resolveRetryPolicy(policy: RetryPolicy | undefined): ResolvedRetryPolicy {
  const given = { ...defaultRetryPolicy, ...withoutUndefined(policy ?? {}) };
  // 0 attempts is the default, as the zero policy of the Go SDK is.
  const resolved = { ...given, maxAttempts: given.maxAttempts === 0 ? defaultRetryPolicy.maxAttempts : given.maxAttempts };
  if (!Number.isInteger(resolved.maxAttempts) || resolved.maxAttempts < 1) {
    throw new RangeError(`retry.maxAttempts must be a whole number, 0 for the default, got ${resolved.maxAttempts}`);
  }
  if (!(resolved.initialBackoffMs >= 0) || !(resolved.maxBackoffMs >= resolved.initialBackoffMs)) {
    throw new RangeError("retry.initialBackoffMs must be from 0 on, and retry.maxBackoffMs at least as long");
  }
  return Object.freeze(resolved);
}

/**
 * Whether a call may be repeated without doing its work twice: any call with
 * an Idempotency-Key; without one, a GET, PUT or DELETE of the control plane,
 * and only a GET or HEAD through the gateway, since the function behind the
 * other methods may not be idempotent.
 */
export function retryableMethod(method: string, hasIdempotencyKey: boolean, gateway: boolean): boolean {
  if (hasIdempotencyKey) {
    return true;
  }
  if (gateway) {
    return method === "GET" || method === "HEAD";
  }
  return method === "GET" || method === "PUT" || method === "DELETE";
}

/** Whether an answer says that nothing ran and the call may be repeated. */
export function retryableStatus(status: number): boolean {
  return status === 429 || status === 503;
}

/**
 * The wait before attempt `attempt + 1`: an exponential backoff with jitter,
 * between half and all of the backoff of that attempt.
 */
export function backoff(policy: ResolvedRetryPolicy, attempt: number, random: () => number = Math.random): number {
  const ceiling = Math.min(policy.maxBackoffMs, policy.initialBackoffMs * 2 ** (attempt - 1));
  return ceiling / 2 + (random() * ceiling) / 2;
}

/** Waits ms milliseconds, or until signal aborts, which rejects with its reason. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function withoutUndefined<T extends object>(value: T): Partial<T> {
  return Object.fromEntries(Object.entries(value).filter(([, v]) => v !== undefined)) as Partial<T>;
}
