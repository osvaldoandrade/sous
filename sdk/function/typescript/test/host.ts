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

  return { value, count, one, won, swapped, ok, status, text, json, bytes, buffer, raw, secret, names, id, charged, answered };
}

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
