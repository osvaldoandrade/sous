// ctx.trigger narrows to the source of its type, and CsEvents gives the
// event of each.

export function source(ctx: CsContext): string {
  const trigger = ctx.trigger;
  switch (trigger.type) {
    case "api":
      return trigger.source.path + trigger.source.mode + (trigger.source.attempt ?? 1);
    case "http":
      return trigger.source.traceparent + (trigger.source.parent_activation_id ?? "");
    case "schedule":
      return trigger.source.schedule_name + trigger.source.tick_id + (trigger.source.retry_of ?? "");
    case "subscription":
      return trigger.source.topic + trigger.source.binding + trigger.source.envelope_id + trigger.source.delivery;
    case "invoke":
      return trigger.source.parent_activation_id + trigger.source.depth + (trigger.source.root_activation_id ?? "");
    case "cadence":
      return trigger.source.workflowId + trigger.source.activityType + trigger.source.attempt;
    default: {
      // Every type is handled.
      const never: never = trigger;
      return never;
    }
  }
}

// @ts-expect-error the source of an unknown trigger has no tick until its type says schedule.
export const tick = (ctx: CsContext) => ctx.trigger.source.tick_id;

// @ts-expect-error there is no such type of trigger.
export const unknownType = (ctx: CsContext) => ctx.trigger.type === "codeq";

export const activity: CsHandler<CsEvents["cadence"]> = (event) => {
  const kind: "cadence.activity" = event.type;
  const input: Uint8Array = Uint8Array.fromBase64(event.input.raw_base64);
  return { kind, task: event.cadence.activityId, codec: event.input.codec, bytes: input.length };
};

export const tick2: CsHandler<CsEvents["schedule"]> = (event) => {
  // The payload of a schedule is any JSON value.
  const payload: unknown = event;
  return payload;
};

export const http: CsHandler<CsEvents["http"]> = (event) => {
  const base64: true = event.isBase64Encoded;
  const route: "$default" = event.routeKey;
  return { statusCode: 200, body: event.rawPath + "?" + event.rawQueryString + event.headers["x-id"] + route + base64 };
};
