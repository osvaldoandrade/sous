import type { Activation } from "./models.js";
import { sleep } from "./retry.js";

// The states of an activation that change; any other is final.
const pendingStatuses: ReadonlySet<string> = new Set(["queued", "running"]);

/** Whether an activation may still change: it is queued or running. */
export function isPending(status: string): boolean {
  return pendingStatuses.has(status);
}

/** How long each read of an activation asks the server to hold its answer. */
export const holdFor = "60s";

/**
 * The ?wait= of a read: a duration such as `30s`, and a whole number of
 * seconds, as they are, and a number of seconds that is not whole in
 * milliseconds, the nearest whole number of them and 1 at least, as the Rust
 * SDK writes it: the server reads whole seconds or a duration, and refuses
 * 0.5.
 */
export function waitParam(wait: string | number | undefined): string | number | undefined {
  if (typeof wait !== "number" || Number.isInteger(wait) || !Number.isFinite(wait)) {
    return wait;
  }
  return `${Math.max(1, Math.round(wait * 1000))}ms`;
}

// A server holds a read with ?wait= until the activation is final or the
// wait is over. One that answers a pending activation sooner did not hold
// it, and is asked again only after a pause.
export const heldAtLeastMs = 1000;
export const firstPauseMs = 100;
export const longestPauseMs = 2000;

/**
 * Reads an activation until it is final, with read, a read that the server
 * holds while the activation is pending.
 */
export async function untilFinal(read: () => Promise<Activation>, signal?: AbortSignal): Promise<Activation> {
  let pause = firstPauseMs;
  for (;;) {
    const started = Date.now();
    const activation = await read();
    if (!isPending(activation.status)) {
      return activation;
    }
    if (Date.now() - started >= heldAtLeastMs) {
      pause = firstPauseMs;
      continue;
    }
    await sleep(pause, signal);
    pause = Math.min(pause * 2, longestPauseMs);
  }
}
