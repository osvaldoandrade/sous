// A handler as an author writes it in TypeScript: the event of the trigger
// that starts it, the context, the response rule and CsError. The test is
// that it type-checks; the lines under @ts-expect-error must not.

const handler: CsHandler<CsHttpEvent> = async (event, ctx) => {
  const body: string = new TextDecoder().decode(Uint8Array.fromBase64(event.body));
  const method: string = event.requestContext.http.method;
  const deadline: number = ctx.deadline_ms;
  const version: number = ctx.ref.version;
  const roles: string[] = ctx.principal.roles;

  if (method !== "POST") {
    throw new CsError("METHOD_NOT_ALLOWED", "only POST", { retryable: false });
  }
  if (deadline - Date.now() < 10) {
    throw new CsError("NO_TIME", undefined, { retryable: true, cause: new Error("late") });
  }

  const response: CsResponse = {
    statusCode: 201,
    headers: { "content-type": "text/plain" },
    body: body + version + roles.length,
    isBase64Encoded: false,
  };
  return response;
};
export default handler;

// The default handler takes any event.
export const anything: CsHandler = (event) => event.whatever;

// CsError is an Error with a code and, when it was said, retryable.
export function describe(e: unknown): string {
  if (e instanceof CsError) {
    const retry: boolean | undefined = e.retryable;
    return e.code + ": " + e.message + " " + String(retry);
  }
  if (e instanceof cs.CsError) {
    return e.code;
  }
  return String(e);
}

// @ts-expect-error a CsError has a code.
export const noCode = new CsError();

// @ts-expect-error retryable is a boolean.
export const wrongRetry = new CsError("X", "m", { retryable: "no" });

// @ts-expect-error code cannot be changed.
export const fixed = (e: CsError) => { e.code = "Y"; };

// @ts-expect-error the response's body is text.
export const badResponse: CsResponse = { statusCode: 200, body: 1 };

// @ts-expect-error the event of an HTTP function is the request.
export const wrongEvent: CsHandler<CsHttpEvent> = (event) => event.payload;
