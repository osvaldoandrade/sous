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
