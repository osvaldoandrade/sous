import assert from "node:assert/strict";
import { test } from "node:test";
import type { Schedule, UpdateScheduleRequest } from "../src/index.js";
import { clientOf, sendError, sendJson, serve } from "./helpers.js";

const nightly: Schedule = {
  tenant: "acme",
  namespace: "payments",
  name: "nightly",
  every_seconds: 0,
  overlap_policy: "queue",
  ref: { function: "report", version: 3 },
  payload: { full: false },
  enabled: true,
  created_at_ms: 7,
  kind: "cron",
  cron: "0 4 * * *",
  tz: "UTC",
};

test("schedules.update puts the body under the name of the schedule and answers the schedule", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, nightly));
  const request: UpdateScheduleRequest = {
    overlap_policy: "queue",
    ref: { function: "report", version: 3 },
    payload: { full: false },
    cron: "0 4 * * *",
    tz: "UTC",
  };
  const updated = await clientOf(server, { namespace: "payments" }).schedules.update("nightly", request, { idempotencyKey: "key-12345678" });
  assert.deepEqual(updated, nightly);
  assert.equal(server.requests.length, 1);
  const sent = server.requests[0];
  assert.equal(sent?.method, "PUT");
  assert.equal(sent?.url, "/v1/tenants/acme/namespaces/payments/schedules/nightly");
  assert.equal(sent?.headers["idempotency-key"], "key-12345678");
  // The body is the request as it is: the name is of the path alone.
  assert.deepEqual(sent?.json(), request);
});

test("schedules.update of a schedule that does not exist is the 404 of the server, and sends nothing more", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 404, "CS_NOT_FOUND", "schedule not found"));
  await assert.rejects(clientOf(server).schedules.update("absent", { every_seconds: 30, ref: { function: "report" } }), {
    status: 404,
    code: "CS_NOT_FOUND",
  });
  assert.deepEqual(
    server.requests.map((r) => `${r.method} ${r.path}`),
    ["PUT /v1/tenants/acme/namespaces/default/schedules/absent"],
  );
});

test("schedules.update is repeated after an answer that says to, as any PUT", async (t) => {
  let calls = 0;
  const server = await serve(t, (_req, res) => {
    calls++;
    if (calls === 1) {
      sendError(res, 503, "CS_CODEQ_UNAVAILABLE", "codeQ is out of reach");
    } else {
      sendJson(res, 200, nightly);
    }
  });
  const updated = await clientOf(server).schedules.update("nightly", { every_seconds: 30, ref: { function: "report" } });
  assert.equal(updated.name, "nightly");
  assert.deepEqual(
    server.requests.map((r) => r.method),
    ["PUT", "PUT"],
  );
});
