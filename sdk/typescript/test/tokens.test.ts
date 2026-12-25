import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiKeyTokenSource, SousError, StaticTokenSource, TokenExchangeError, VERSION, type TokenRequest, type TokenSource } from "../src/index.js";
import { clientOf, sendError, sendJson, serve } from "./helpers.js";

const info = {
  version: "v1.2.3",
  api_version: "v1",
  limits: {
    max_bundle_bytes: 1,
    max_request_body_bytes: 1,
    max_web_body_bytes: 1,
    max_timeout_ms: 1,
    max_memory_mb: 1,
    max_concurrency: 1,
    draft_ttl_seconds: 1,
  },
  features: { runtimes: ["cs-js"], cadence: false, signing_required: false },
};
const whoami = { sub: "svc", tenant: "acme", roles: ["admin"], expires_at: 0 };

// A token source that gives tokens[0], and the next token each time a call
// says that the one it had was refused.
class Rotating implements TokenSource {
  readonly requests: TokenRequest[] = [];
  #current = 0;
  constructor(private readonly tokens: string[]) {}
  token(request: TokenRequest = {}): Promise<string> {
    this.requests.push(request);
    if (request.refused !== undefined && this.#current < this.tokens.length - 1) {
      this.#current++;
    }
    return Promise.resolve(this.tokens[this.#current] ?? "");
  }
}

test("a call without a token source carries no Authorization", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, whoami));
  await clientOf(server).auth.whoami();
  assert.equal(server.requests[0]?.headers.authorization, undefined);
});

test("a static token is the bearer of every call", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, whoami));
  const sous = clientOf(server, { tokenSource: new StaticTokenSource("  tok-1 ") });
  await sous.auth.whoami();
  await sous.auth.whoami();
  assert.deepEqual(
    server.requests.map((r) => r.headers.authorization),
    ["Bearer tok-1", "Bearer tok-1"],
  );
  assert.throws(() => new StaticTokenSource(" "), TypeError);
});

test("a source that gives an empty token sends no Authorization", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, whoami));
  const empty: TokenSource = { token: () => Promise.resolve("") };
  await clientOf(server, { tokenSource: empty }).auth.whoami();
  assert.equal(server.requests.length, 1);
  assert.equal(server.requests[0]?.headers.authorization, undefined);
});

test("a 401 asks the source for a new token once, then retries the call once", async (t) => {
  const server = await serve(t, (req, res) =>
    req.headers.authorization === "Bearer new"
      ? sendJson(res, 200, whoami)
      : sendError(res, 401, "CS_AUTHN_EXPIRED_TOKEN", "the token has expired"),
  );
  const source = new Rotating(["old", "new"]);
  // A 401 means that nothing ran: even a POST without a key, under a policy
  // without retries, is sent again with the new token.
  await clientOf(server, { tokenSource: source, retry: { maxAttempts: 1 } }).functions.create({ name: "x" });
  assert.deepEqual(
    server.requests.map((r) => r.headers.authorization),
    ["Bearer old", "Bearer new"],
  );
  assert.deepEqual(
    source.requests.map((r) => r.refused),
    [undefined, "old"],
  );
});

test("a second 401 is the error: the renewal is done once", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 401, "CS_AUTHN_INVALID_TOKEN", "not for this installation"));
  const source = new Rotating(["a", "b", "c"]);
  await assert.rejects(clientOf(server, { tokenSource: source }).auth.whoami(), {
    status: 401,
    code: "CS_AUTHN_INVALID_TOKEN",
  });
  assert.deepEqual(
    server.requests.map((r) => r.headers.authorization),
    ["Bearer a", "Bearer b"],
  );
  assert.equal(source.requests.filter((r) => r.refused !== undefined).length, 1);
});

test("a source that has no other token ends the call at the 401", async (t) => {
  const server = await serve(t, (_req, res) => sendError(res, 401, "CS_AUTHN_EXPIRED_TOKEN", "expired"));
  await assert.rejects(clientOf(server, { tokenSource: new StaticTokenSource("fixed") }).auth.whoami(), { status: 401 });
  assert.equal(server.requests.length, 1);
});

test("the calls that need no token never ask the source", async (t) => {
  const server = await serve(t, (req, res) => {
    if (req.path === "/v1/auth/provider") {
      sendJson(res, 200, { provider: "tikti", issuer: "i", token_url: "http://t/v1/oauth2/token", audience: "sous" });
    } else if (req.path === "/v1/info") {
      sendJson(res, 200, info);
    } else {
      sendJson(res, 200, { status: req.path === "/healthz" ? "ok" : "ready" });
    }
  });
  const refusing: TokenSource = { token: () => Promise.reject(new Error("asked for a token")) };
  const sous = clientOf(server, { tokenSource: refusing });
  await sous.health.live();
  await sous.health.ready();
  await sous.info.get();
  await sous.auth.provider();
  assert.ok(server.requests.every((r) => r.headers.authorization === undefined));
});

test("an API key is exchanged through client_credentials, and the token is cached", async (t) => {
  const server = await serve(t, (req, res) => {
    if (req.path === "/v1/oauth2/token") {
      sendJson(res, 200, { access_token: "tok-1", token_type: "Bearer", expires_in: 300 });
      return;
    }
    sendJson(res, 200, whoami);
  });
  const source = new ApiKeyTokenSource({ apiKey: " key-123 \n", tokenUrl: `${server.url}/v1/oauth2/token` });
  const sous = clientOf(server, { tokenSource: source });
  await sous.auth.whoami();
  await sous.auth.whoami();
  const exchanges = server.requests.filter((r) => r.path === "/v1/oauth2/token");
  assert.equal(exchanges.length, 1);
  const exchange = exchanges[0];
  assert.equal(exchange?.method, "POST");
  assert.equal(exchange?.headers["content-type"], "application/x-www-form-urlencoded");
  assert.deepEqual(Object.fromEntries(new URLSearchParams(exchange?.body.toString("utf8"))), {
    grant_type: "client_credentials",
    client_secret: "key-123",
  });
  assert.deepEqual(
    server.requests.filter((r) => r.path === "/v1/auth/whoami").map((r) => r.headers.authorization),
    ["Bearer tok-1", "Bearer tok-1"],
  );
});

test("the token URL comes from GET /v1/auth/provider when it is not given", async (t) => {
  const server = await serve(t, (req, res) => {
    if (req.path === "/v1/auth/provider") {
      sendJson(res, 200, { provider: "tikti", issuer: "i", token_url: `http://${req.headers.host}/tikti/token`, audience: "sous" });
    } else if (req.path === "/tikti/token") {
      sendJson(res, 200, { access_token: "tok-d", expires_in: 300 });
    } else {
      sendJson(res, 200, whoami);
    }
  });
  const sous = clientOf(server, { tokenSource: new ApiKeyTokenSource({ apiKey: "k", baseUrl: server.url }) });
  await sous.auth.whoami();
  await sous.auth.whoami();
  assert.deepEqual(
    server.requests.map((r) => r.path),
    ["/v1/auth/provider", "/tikti/token", "/v1/auth/whoami", "/v1/auth/whoami"],
  );
  assert.equal(server.requests[1]?.headers.authorization, undefined);
});

test("the requests of an API-key source name the SDK, after the product of the caller, as in Go", async (t) => {
  const server = await serve(t, (req, res) => {
    if (req.path === "/v1/auth/provider") {
      sendJson(res, 200, { provider: "tikti", issuer: "i", token_url: `http://${req.headers.host}/token`, audience: "sous" });
    } else {
      sendJson(res, 200, { access_token: "tok", expires_in: 300 });
    }
  });
  await new ApiKeyTokenSource({ apiKey: "k", baseUrl: server.url }).token();
  await new ApiKeyTokenSource({ apiKey: "k", baseUrl: server.url, userAgent: " deployer/2.1 " }).token();
  assert.deepEqual(
    server.requests.map((r) => [r.path, r.headers["user-agent"]]),
    [
      ["/v1/auth/provider", `sous-ts/${VERSION}`],
      ["/token", `sous-ts/${VERSION}`],
      ["/v1/auth/provider", `deployer/2.1 sous-ts/${VERSION}`],
      ["/token", `deployer/2.1 sous-ts/${VERSION}`],
    ],
  );
});

test("calls that wait for a token at once share one exchange", async (t) => {
  const server = await serve(t, (req, res) => {
    if (req.path === "/token") {
      setTimeout(() => sendJson(res, 200, { access_token: "shared", expires_in: 60 }), 30);
      return;
    }
    sendJson(res, 200, whoami);
  });
  const sous = clientOf(server, { tokenSource: new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token` }) });
  await Promise.all([sous.auth.whoami(), sous.auth.whoami(), sous.auth.whoami()]);
  assert.equal(server.requests.filter((r) => r.path === "/token").length, 1);
});

test("a token is renewed a minute before it expires, and the caller waits for the renewal, as in Go and Rust", async (t) => {
  let issued = 0;
  const server = await serve(t, (_req, res) => {
    issued++;
    sendJson(res, 200, { access_token: `tok-${issued}`, expires_in: 300 });
  });
  let now = 1_000_000;
  const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token`, now: () => now });
  assert.equal(await source.token(), "tok-1");
  now += 239_000;
  assert.equal(await source.token(), "tok-1", "a token with 61 s left is kept");
  now += 2_000;
  assert.equal(await source.token(), "tok-2", "a token within a minute of its end is renewed, and the caller gets the new one");
  now += 300_000;
  assert.equal(await source.token(), "tok-3", "an expired token is never used");
  assert.equal(issued, 3);
});

test("a token is renewed a fifth of its lifetime before it expires, a minute at most, and renewBeforeMs is half of it at most, as in Go", async (t) => {
  let issued = 0;
  let expiresIn = 100;
  const server = await serve(t, (_req, res) => {
    issued++;
    sendJson(res, 200, { access_token: `tok-${issued}`, expires_in: expiresIn });
  });
  let now = 1_000_000;
  // The token the source gives at each time, in seconds after its first exchange.
  const tokensAt = async (options: { renewBeforeMs?: number }, ...seconds: number[]): Promise<string[]> => {
    const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token`, now: () => now, ...options });
    const start = now;
    const tokens = [await source.token()];
    for (const second of seconds) {
      now = start + second * 1000;
      tokens.push(await source.token());
    }
    return tokens;
  };
  // 100 s of lifetime: a fifth of it, 20 s before it expires.
  assert.deepEqual(await tokensAt({}, 79, 81), ["tok-1", "tok-1", "tok-2"]);
  // renewBeforeMs above a fifth of the lifetime, and above half of it.
  assert.deepEqual(await tokensAt({ renewBeforeMs: 40_000 }, 59, 61), ["tok-3", "tok-3", "tok-4"]);
  assert.deepEqual(await tokensAt({ renewBeforeMs: 90_000 }, 49, 51), ["tok-5", "tok-5", "tok-6"]);
  // 0 is the default, as in Go.
  assert.deepEqual(await tokensAt({ renewBeforeMs: 0 }, 79, 81), ["tok-7", "tok-7", "tok-8"]);
  // An hour of lifetime: a minute before it expires.
  expiresIn = 3600;
  assert.deepEqual(await tokensAt({}, 3539, 3541), ["tok-9", "tok-9", "tok-10"]);
});

test("callers that need a token while it is renewed share the exchange, and all get the new token", async (t) => {
  let issued = 0;
  const server = await serve(t, (_req, res) => {
    issued++;
    setTimeout(() => sendJson(res, 200, { access_token: `tok-${issued}`, expires_in: 300 }), issued === 1 ? 0 : 30);
  });
  let now = 1_000_000;
  const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token`, now: () => now });
  assert.equal(await source.token(), "tok-1");
  now += 250_000;
  const [one, other, access] = await Promise.all([source.token(), source.token(), source.accessToken()]);
  assert.deepEqual([one, other, access.token], ["tok-2", "tok-2", "tok-2"]);
  assert.equal(issued, 2);
});

test("a renewal that fails while the token is still valid gives that token, and the next one waits ten seconds", async (t) => {
  let exchanges = 0;
  let failing = false;
  const server = await serve(t, (_req, res) => {
    exchanges++;
    if (failing) {
      sendJson(res, 503, { error: "temporarily_unavailable" });
    } else {
      sendJson(res, 200, { access_token: `tok-${exchanges}`, expires_in: 300 });
    }
  });
  let now = 1_000_000;
  const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token`, now: () => now });
  assert.equal(await source.token(), "tok-1");
  failing = true;
  now += 250_000;
  assert.equal(await source.token(), "tok-1", "the renewal failed: the token that is still valid");
  assert.equal(exchanges, 2, "the caller waited for the renewal");
  now += 9_000;
  assert.equal(await source.token(), "tok-1");
  assert.equal(exchanges, 2, "no renewal within ten seconds of the one that failed");
  failing = false;
  now += 1_000;
  assert.equal(await source.token(), "tok-3", "ten seconds on, the caller waits for a new renewal");
  // A token that has expired is never given: a renewal that fails then is the caller's error.
  failing = true;
  now += 300_000;
  await assert.rejects(source.token(), TokenExchangeError);
});

test("accessToken gives the token with when it expires: its expires_in from the exchange", async (t) => {
  let issued = 0;
  const server = await serve(t, (_req, res) => {
    issued++;
    sendJson(res, 200, { access_token: `tok-${issued}`, expires_in: 300 });
  });
  let now = 1_000_000;
  const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token`, now: () => now });
  const first = await source.accessToken();
  assert.deepEqual(first, { token: "tok-1", expiresAt: new Date(1_300_000) });
  now += 200_000;
  assert.deepEqual(await source.accessToken(), first, "a token that is still valid comes with the expiry it had");
  assert.equal(await source.token(), "tok-1", "token gives the same token");
  // The date is the caller's own: changing it changes nothing in the source.
  first.expiresAt.setTime(0);
  assert.equal((await source.accessToken()).expiresAt.getTime(), 1_300_000);
  now += 50_000;
  assert.deepEqual(
    await source.accessToken(),
    { token: "tok-2", expiresAt: new Date(1_550_000) },
    "a token within a minute of its end is renewed, and the new one expires 300 s after its exchange",
  );
  assert.equal(issued, 2);
});

test("callers of accessToken that wait for a token at once share one exchange, and its expiry", async (t) => {
  const server = await serve(t, (_req, res) => {
    setTimeout(() => sendJson(res, 200, { access_token: "shared", expires_in: 60 }), 30);
  });
  const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token`, now: () => 5_000 });
  const [one, other, token] = await Promise.all([source.accessToken(), source.accessToken(), source.token()]);
  assert.deepEqual(one, { token: "shared", expiresAt: new Date(65_000) });
  assert.deepEqual(other, one);
  assert.equal(token, "shared");
  assert.equal(server.requests.length, 1);
});

test("accessToken replaces a refused token, with the expiry of the new one", async (t) => {
  let issued = 0;
  const server = await serve(t, (_req, res) => {
    issued++;
    sendJson(res, 200, { access_token: `tok-${issued}`, expires_in: 300 });
  });
  let now = 1_000_000;
  const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token`, now: () => now });
  assert.equal(await source.token(), "tok-1");
  now += 10_000;
  const renewed = { token: "tok-2", expiresAt: new Date(1_310_000) };
  assert.deepEqual(await source.accessToken({ refused: "tok-1" }), renewed);
  assert.deepEqual(await source.accessToken({ refused: "tok-1" }), renewed, "another call already renewed it");
  assert.equal(issued, 2);
});

test("the lifetime of a token is a year at most, so that its expiry is a date", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { access_token: "tok", expires_in: 1e300 }));
  const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token`, now: () => 1_000_000 });
  const { expiresAt } = await source.accessToken();
  assert.equal(expiresAt.getTime(), 1_000_000 + 366 * 86_400_000);
});

test("a refused token is replaced by a new exchange, unless another call already renewed it", async (t) => {
  let issued = 0;
  const server = await serve(t, (_req, res) => {
    issued++;
    sendJson(res, 200, { access_token: `tok-${issued}`, expires_in: 300 });
  });
  const source = new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token` });
  assert.equal(await source.token(), "tok-1");
  assert.equal(await source.token({ refused: "tok-1" }), "tok-2");
  assert.equal(await source.token({ refused: "tok-1" }), "tok-2");
  assert.equal(issued, 2);
});

test("an API key that Tikti refuses is a TokenExchangeError, and the call is not sent", async (t) => {
  const server = await serve(t, (req, res) =>
    req.path === "/token" ? sendJson(res, 401, { error: "invalid_client" }) : sendJson(res, 200, whoami),
  );
  const sous = clientOf(server, { tokenSource: new ApiKeyTokenSource({ apiKey: "bad", tokenUrl: `${server.url}/token` }) });
  const error = await sous.auth.whoami().catch((e: unknown) => e);
  assert.ok(error instanceof TokenExchangeError);
  assert.equal(error.refused, true);
  assert.equal(error.reason, "invalid_client");
  assert.equal(error.status, 401);
  assert.ok(!error.message.includes("bad"), "the message does not hold the key");
  assert.deepEqual(
    server.requests.map((r) => r.path),
    ["/token"],
  );
});

test("an answer of Tikti without a token is a TokenExchangeError that is not a refusal", async (t) => {
  const server = await serve(t, (_req, res) => sendJson(res, 200, { token_type: "Bearer" }));
  const error = await new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token` }).token().catch((e: unknown) => e);
  assert.ok(error instanceof TokenExchangeError);
  assert.equal(error.refused, false);
});

test("an answer of Tikti or of the provider larger than 64 KiB is an error, not read", async (t) => {
  const padding = "a".repeat(65 * 1024);
  const server = await serve(t, (req, res) => {
    if (req.path === "/v1/auth/provider") {
      sendJson(res, 200, { provider: "tikti", issuer: "i", token_url: `http://${req.headers.host}/token`, audience: "sous", padding });
    } else {
      sendJson(res, 200, { access_token: "tok-large", expires_in: 300, padding });
    }
  });
  const exchanged = await new ApiKeyTokenSource({ apiKey: "k", tokenUrl: `${server.url}/token` }).token().catch((e: unknown) => e);
  assert.ok(exchanged instanceof TokenExchangeError, `the token URL: ${String(exchanged)}`);
  assert.equal(exchanged.refused, false);
  const discovered = await new ApiKeyTokenSource({ apiKey: "k", baseUrl: server.url }).token().catch((e: unknown) => e);
  assert.ok(discovered instanceof SousError, `the provider: ${String(discovered)}`);
  // The key was not sent on the word of that answer.
  assert.deepEqual(
    server.requests.map((r) => r.path),
    ["/token", "/v1/auth/provider"],
  );
});

test("an API key source needs a key and a way to the token URL", () => {
  assert.throws(() => new ApiKeyTokenSource({ apiKey: "  ", tokenUrl: "http://t/token" }), TypeError);
  assert.throws(() => new ApiKeyTokenSource({ apiKey: "k" }), TypeError);
  assert.throws(() => new ApiKeyTokenSource({ apiKey: "k", tokenUrl: "ftp://t/token" }), TypeError);
});

test("through the gateway, only the gateway's own 401 renews the token: the function's is its answer", async (t) => {
  const server = await serve(t, (_req, res) => {
    res.writeHead(401, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "log in to this app" }));
  });
  const source = new Rotating(["a", "b"]);
  const response = await clientOf(server, { tokenSource: source }).invocations.http("app", "prod", { method: "POST", body: "{}" });
  assert.equal(response.status, 401);
  assert.equal(server.requests.length, 1);
  assert.equal(source.requests.filter((r) => r.refused !== undefined).length, 0);
});
