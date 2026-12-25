import assert from "node:assert/strict";
import type { ServerResponse } from "node:http";
import { test } from "node:test";
import { SousApiError, SousError } from "../src/index.js";
import { activation, clientOf, collect, sendError, sendJson, serve } from "./helpers.js";

function ndjson(res: ServerResponse, ...values: unknown[]): void {
  res.writeHead(200, { "content-type": "application/x-ndjson" });
  res.end(values.map((v) => `${JSON.stringify(v)}\n`).join(""));
}

test("listPage returns the JSON page of the operation", async (t) => {
  const page = { chunks: ["[info] c", "[info] d"], cursor: "4", next_cursor: "4", truncated: false };
  const server = await serve(t, (_req, res) => sendJson(res, 200, page));
  assert.deepEqual(await clientOf(server).logs.listPage("a1", { cursor: "2", limit: 2 }), page);
  assert.equal(server.requests[0]?.url, "/v1/tenants/acme/activations/a1/logs?limit=2&cursor=2");
});

test("list reads the NDJSON pages of the log to its end, each line with its offset", async (t) => {
  const server = await serve(t, (req, res) =>
    req.query.get("cursor") === "2"
      ? ndjson(res, { offset: 2, line: "c" }, { eof: true, next_cursor: "3", truncated: false })
      : ndjson(res, { offset: 0, line: "a" }, { offset: 1, line: "b" }, { eof: false, next_cursor: "2", truncated: false }),
  );
  const lines = await collect(clientOf(server).logs.list("a1", { limit: 2 }));
  assert.deepEqual(lines, [
    { offset: 0, line: "a" },
    { offset: 1, line: "b" },
    { offset: 2, line: "c" },
  ]);
  assert.deepEqual(
    server.requests.map((r) => r.url),
    ["/v1/tenants/acme/activations/a1/logs?format=ndjson&limit=2", "/v1/tenants/acme/activations/a1/logs?format=ndjson&cursor=2&limit=2"],
  );
});

test("list does not wait for an activation that runs: an empty page ends it", async (t) => {
  const server = await serve(t, (_req, res) => ndjson(res, { eof: false, next_cursor: "0", truncated: false }));
  assert.deepEqual(await collect(clientOf(server).logs.list("a1")), []);
  assert.equal(server.requests.length, 1);
});

test("list reads on after a page that is not full, and ends at a cursor that does not move", async (t) => {
  // Two lines, one line, then a page that names its own cursor as the next.
  const server = await serve(t, (req, res) => {
    switch (req.query.get("cursor")) {
      case null:
        return ndjson(res, { offset: 0, line: "a" }, { offset: 1, line: "b" }, { eof: false, next_cursor: "2", truncated: false });
      case "2":
        return ndjson(res, { offset: 2, line: "c" }, { eof: false, next_cursor: "3", truncated: false });
      default:
        return ndjson(res, { offset: 3, line: "again" }, { eof: false, next_cursor: "3", truncated: false });
    }
  });
  const lines: string[] = [];
  for await (const entry of clientOf(server).logs.list("a1")) {
    lines.push(entry.line);
    if (lines.length > 8) {
      break;
    }
  }
  assert.deepEqual(lines, ["a", "b", "c", "again"]);
  assert.equal(server.requests.length, 3);
});

test("a line of a kind the SDK does not know is skipped: v1 only grows", async (t) => {
  const server = await serve(t, (_req, res) =>
    ndjson(
      res,
      { offset: 0, line: "a" },
      { heartbeat: true },
      { notice: "of a newer server", at: 3 },
      { offset: 1, line: "b", stream: "stderr" },
      { eof: true, next_cursor: "2", truncated: false },
    ),
  );
  const sous = clientOf(server);
  const want = [
    { offset: 0, line: "a" },
    { offset: 1, line: "b", stream: "stderr" },
  ];
  assert.deepEqual(await collect(sous.logs.list("a1")), want);
  assert.deepEqual(await collect(sous.logs.follow("a1")), want);
});

test("follow streams a complete log as NDJSON and ends at its trailer", async (t) => {
  const server = await serve(t, (_req, res) =>
    ndjson(
      res,
      { offset: 0, line: "[info] hello" },
      { offset: 1, line: "[error] Error: boom\n    at handler (function.js:3:9)" },
      { eof: true, next_cursor: "2", truncated: false },
    ),
  );
  const entries = await collect(clientOf(server).logs.follow("a1"));
  assert.deepEqual(entries, [
    { offset: 0, line: "[info] hello" },
    { offset: 1, line: "[error] Error: boom\n    at handler (function.js:3:9)" },
  ]);
  assert.equal(server.requests.length, 1);
  assert.equal(server.requests[0]?.url, "/v1/tenants/acme/activations/a1/logs?format=ndjson&wait=60s");
  assert.equal(server.requests[0]?.headers.accept, "application/x-ndjson");
});

test("follow yields each entry as it arrives, before its page ends", { timeout: 5000 }, async (t) => {
  let release = (): void => undefined;
  const released = new Promise<void>((resolve) => {
    release = resolve;
  });
  const server = await serve(t, async (_req, res) => {
    res.writeHead(200, { "content-type": "application/x-ndjson" });
    res.write(`${JSON.stringify({ offset: 0, line: "first" })}\n`);
    await released;
    res.end(`${JSON.stringify({ offset: 1, line: "second" })}\n${JSON.stringify({ eof: true, next_cursor: "2", truncated: false })}\n`);
  });
  const seen: string[] = [];
  for await (const entry of clientOf(server).logs.follow("a1")) {
    seen.push(entry.line);
    release();
  }
  assert.deepEqual(seen, ["first", "second"]);
});

test("follow waits for a running activation, then reads its log to the end", async (t) => {
  const server = await serve(t, (req, res) => {
    if (req.path.endsWith("/a1")) {
      sendJson(res, 200, activation("a1", "success"));
    } else if (req.query.get("cursor") === "0") {
      ndjson(res, { offset: 0, line: "done" }, { eof: true, next_cursor: "1", truncated: false });
    } else {
      ndjson(res, { eof: false, next_cursor: "0", truncated: false });
    }
  });
  const entries = await collect(clientOf(server).logs.follow("a1"));
  assert.deepEqual(entries, [{ offset: 0, line: "done" }]);
  assert.deepEqual(
    server.requests.map((r) => r.url),
    [
      "/v1/tenants/acme/activations/a1/logs?format=ndjson&wait=60s",
      "/v1/tenants/acme/activations/a1",
      "/v1/tenants/acme/activations/a1/logs?format=ndjson&cursor=0",
    ],
  );
});

test("follow reads a live log as it is written, each read held until there is a line", async (t) => {
  let empty = 0;
  const server = await serve(t, (req, res) => {
    if (req.path.endsWith("/a1")) {
      sendJson(res, 200, activation("a1", "running"));
    } else if (req.query.get("cursor") === "2") {
      ndjson(res, { eof: true, next_cursor: "2", truncated: false });
    } else if (req.query.get("cursor") === "1" && empty++ > 0) {
      ndjson(res, { offset: 1, line: "b" }, { eof: false, next_cursor: "2", truncated: false });
    } else if (req.query.get("cursor") === "1") {
      ndjson(res, { eof: false, next_cursor: "1", truncated: false });
    } else {
      ndjson(res, { offset: 0, line: "a" }, { eof: false, next_cursor: "1", truncated: false });
    }
  });
  const entries = await collect(clientOf(server).logs.follow("a1"));
  assert.deepEqual(entries, [
    { offset: 0, line: "a" },
    { offset: 1, line: "b" },
  ]);
  assert.deepEqual(
    server.requests.map((r) => r.url),
    [
      "/v1/tenants/acme/activations/a1/logs?format=ndjson&wait=60s",
      "/v1/tenants/acme/activations/a1/logs?format=ndjson&wait=60s&cursor=1",
      "/v1/tenants/acme/activations/a1",
      "/v1/tenants/acme/activations/a1/logs?format=ndjson&wait=60s&cursor=1",
      "/v1/tenants/acme/activations/a1/logs?format=ndjson&wait=60s&cursor=2",
    ],
  );
});

test("follow goes on with the live log of an activation not on record yet, once it read lines of it", async (t) => {
  let empty = 0;
  const server = await serve(t, (req, res) => {
    if (!req.path.endsWith("/logs")) {
      sendError(res, 404, "CS_NOT_FOUND", "activation not found");
    } else if (req.query.get("cursor") === "1" && empty++ > 0) {
      ndjson(res, { offset: 1, line: "b" }, { eof: true, next_cursor: "2", truncated: false });
    } else if (req.query.get("cursor") === "1") {
      ndjson(res, { eof: false, next_cursor: "1", truncated: false });
    } else {
      ndjson(res, { offset: 0, line: "a" }, { eof: false, next_cursor: "1", truncated: false });
    }
  });
  const entries = await collect(clientOf(server).logs.follow("a1"));
  assert.deepEqual(
    entries.map((e) => e.line),
    ["a", "b"],
  );
});

test("follow reads the next page of a long log at once", async (t) => {
  const server = await serve(t, (req, res) =>
    req.query.get("cursor") === "1"
      ? ndjson(res, { offset: 1, line: "b" }, { eof: true, next_cursor: "2", truncated: false })
      : ndjson(res, { offset: 0, line: "a" }, { eof: false, next_cursor: "1", truncated: false }),
  );
  const entries = await collect(clientOf(server).logs.follow("a1", { limit: 1 }));
  assert.deepEqual(
    entries.map((e) => e.line),
    ["a", "b"],
  );
  assert.equal(server.requests.length, 2);
});

test("follow ends at a final activation whose log never becomes whole", async (t) => {
  const server = await serve(t, (req, res) =>
    req.path.endsWith("/logs")
      ? ndjson(res, { eof: false, next_cursor: "0", truncated: false })
      : sendJson(res, 200, activation("a1", "error")),
  );
  assert.deepEqual(await collect(clientOf(server).logs.follow("a1")), []);
  assert.equal(server.requests.filter((r) => !r.path.endsWith("/logs")).length, 1);
});

test("once the activation ended, follow reads its log three more times at most, 100, 200 and 400 ms apart, as Go and Rust do", async (t) => {
  const readAt: number[] = [];
  const server = await serve(t, (req, res) => {
    if (req.path.endsWith("/logs")) {
      readAt.push(Date.now());
      ndjson(res, { eof: false, next_cursor: "0", truncated: false });
    } else {
      sendJson(res, 200, activation("a1", "success"));
    }
  });
  assert.deepEqual(await collect(clientOf(server).logs.follow("a1")), []);
  // The read the server holds, the read of the activation, a read at once,
  // then the three after a pause.
  assert.deepEqual(
    server.requests.map((r) => (r.path.endsWith("/logs") ? r.url.replace(/.*\/logs/, "logs") : "activation")),
    ["logs?format=ndjson&wait=60s", "activation", "logs?format=ndjson&cursor=0", "logs?format=ndjson&cursor=0", "logs?format=ndjson&cursor=0", "logs?format=ndjson&cursor=0"],
  );
  // A timer may fire a millisecond early, never later than it is asked to.
  const pauses = readAt.slice(1).map((at, i) => at - (readAt[i] ?? at));
  for (const [i, pause] of [100, 200, 400].entries()) {
    assert.ok((pauses[i + 1] ?? 0) >= pause - 2, `pause ${i + 1} of ${pauses[i + 1]} ms, not ${pause}`);
  }
});

test("leaving the loop lets go of the answer that streams", { timeout: 5000 }, async (t) => {
  let closed = (): void => undefined;
  const gone = new Promise<void>((resolve) => {
    closed = resolve;
  });
  const server = await serve(t, (_req, res) => {
    res.on("close", () => closed());
    res.writeHead(200, { "content-type": "application/x-ndjson" });
    res.write(`${JSON.stringify({ offset: 0, line: "first" })}\n`);
  });
  for await (const entry of clientOf(server).logs.follow("a1")) {
    assert.equal(entry.line, "first");
    break;
  }
  await gone;
});

test("a log that breaks off before its trailer is an error", async (t) => {
  const server = await serve(t, (_req, res) => ndjson(res, { offset: 0, line: "a" }));
  await assert.rejects(collect(clientOf(server).logs.follow("a1")), SousError);
});

test("following an activation that does not exist is CS_NOT_FOUND", async (t) => {
  const server = await serve(t, (req, res) =>
    req.path.endsWith("/logs")
      ? ndjson(res, { eof: false, next_cursor: "0", truncated: false })
      : sendError(res, 404, "CS_NOT_FOUND", "activation not found"),
  );
  await assert.rejects(collect(clientOf(server).logs.follow("nope")), (e: unknown) => e instanceof SousApiError && e.code === "CS_NOT_FOUND");
});
