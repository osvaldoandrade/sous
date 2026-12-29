// The host calls of the global cs, with what they take and answer.

export function host(ctx: CsContext): unknown {
  cs.log.info("request", ctx.activation_id, { n: 1 }, new Error("e"));
  cs.log.warn();
  cs.log.error("x");

  const value: unknown = cs.kv.get("ctr:a");
  cs.kv.set("ctr:a", { at: ctx.deadline_ms }, { ttlSeconds: 60 });
  cs.kv.set("ctr:b", 1);
  cs.kv.del("ctr:a");
  const count: number = cs.kv.incr("ctr:n", 2, { ttlSeconds: 3600 });
  const one: number = cs.kv.incr("ctr:n");
  const won: boolean = cs.kv.setIf("ctr:lock", ctx.activation_id, { ifAbsent: true, ttlSeconds: 30 });
  const swapped: boolean = cs.kv.setIf("ctr:lock", "next", { equals: ctx.activation_id });

  cs.codeq.publish("jobs.done", { id: 1 });
  cs.codeq.publish("jobs.ping");

  const res = cs.http.fetch("https://api.example.com/x", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: { q: 1 },
    timeoutMs: 500,
  });
  const ok: boolean = res.ok;
  const status: number = res.status;
  const text: string = res.text();
  const json: unknown = res.json();
  const bytes: Uint8Array = res.bytes();
  const buffer: ArrayBuffer = res.arrayBuffer();
  const raw: string = res.body;

  const secret: string | null = cs.env.get("API_KEY");
  const names: string[] = cs.env.list();

  const answer = cs.invoke("billing/charge@prod", { amount: 1 }, { timeoutMs: 1000 });
  const id: string = answer.activationId;
  const charged: unknown = answer.json();
  const answered: string = answer.text();

  if (ctx.trigger.type === "cadence") {
    cs.cadence.heartbeat({ step: 1 });
  }

  const run: CsWorkflowRun = cs.cadence.startWorkflow({
    domain: "orders",
    workflowId: "order-" + ctx.activation_id,
    workflowType: "OrderFlow",
    taskList: "orders",
    input: { sku: "a-1" },
    executionStartToCloseTimeoutSeconds: 3600,
    taskStartToCloseTimeoutSeconds: 10,
    workflowIdReusePolicy: "RejectDuplicate",
    retryPolicy: { initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 3, nonRetriableErrorReasons: ["bad"] },
    cronSchedule: "*/5 * * * *",
    memo: { owner: "shop" },
    searchAttributes: { CustomKeywordField: "paid", CustomIntField: 7 },
  });
  const ref = { domain: "orders", workflowId: run.workflowId, runId: run.runId };
  cs.cadence.signalWorkflow({ ...ref, signalName: "paid", input: { amount: 7 } });
  const signaled: CsWorkflowRun = cs.cadence.signalWithStartWorkflow({
    domain: "orders",
    workflowId: "cart-1",
    workflowType: "CartFlow",
    taskList: "carts",
    executionStartToCloseTimeoutSeconds: 600,
    signalName: "add",
    signalInput: { sku: "b-2" },
    searchAttributes: { CustomKeywordField: "cart" },
  });
  const state: unknown = cs.cadence.queryWorkflow({ ...ref, queryType: "state", args: ["full"] });
  const described: CsWorkflowDescription = cs.cadence.describeWorkflow({ domain: "orders", workflowId: run.workflowId });
  const open: boolean = described.status === "OPEN" && described.closeStatus === null && described.closeTimeMs === null;
  const started: number = described.startTimeMs;
  const attributes: Record<string, unknown> = described.searchAttributes;
  const result: unknown = cs.cadence.workflowResult({ ...ref, timeoutMs: 2000 });
  cs.cadence.cancelWorkflow({ ...ref, cause: "customer left" });
  cs.cadence.terminateWorkflow({ domain: "orders", workflowId: run.workflowId, reason: "stuck", details: { step: 3 } });

  return {
    value, count, one, won, swapped, ok, status, text, json, bytes, buffer, raw, secret, names, id, charged, answered,
    signaled, state, open, started, attributes, result,
  };
}

// @ts-expect-error a start says how long the run may take.
export const noTimeout = () => cs.cadence.startWorkflow({ domain: "d", workflowId: "w", workflowType: "T", taskList: "t" });

// @ts-expect-error a policy of reuse is one Cadence has.
export const badPolicy = () => cs.cadence.startWorkflow({ domain: "d", workflowId: "w", workflowType: "T", taskList: "t", executionStartToCloseTimeoutSeconds: 1, workflowIdReusePolicy: "Sometimes" });

// @ts-expect-error a signal has a name.
export const noSignalName = () => cs.cadence.signalWorkflow({ domain: "d", workflowId: "w" });

// @ts-expect-error a description has no result.
export const noResult = (d: CsWorkflowDescription) => d.result;

// @ts-expect-error incr adds a number.
export const badIncr = () => cs.kv.incr("ctr:n", "1");

// @ts-expect-error setIf needs a condition.
export const noCondition = () => cs.kv.setIf("ctr:lock", 1);

// @ts-expect-error a condition is ifAbsent or equals.
export const badCondition = () => cs.kv.setIf("ctr:lock", 1, { ifPresent: true });

// @ts-expect-error a secret may be missing.
export const secretIsString: string = cs.env.get("API_KEY");

// @ts-expect-error there is no such namespace.
export const noSql = () => cs.sql.query("x");
