// @ts-check
/// <reference path="../../../../internal/runtime/types/cs.d.ts" />

const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/**
 * Decodes standard base64 into text, a character per byte: the bodies the
 * scenarios send are ASCII.
 * @param {string} encoded
 * @returns {string}
 */
function decode(encoded) {
  let text = "";
  let value = 0;
  let bits = 0;
  for (const c of encoded) {
    const digit = ALPHABET.indexOf(c);
    if (digit < 0) {
      continue; // the padding
    }
    value = ((value << 6) | digit) & 0xffffff;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      text += String.fromCharCode((value >> bits) & 0xff);
    }
  }
  return text;
}

/**
 * Answers a request through the gateway with what it saw: its method, path,
 * query and x-greeting header in headers of the answer, and its body as the
 * body. A POST is answered 201, a path that ends in /missing 404, and one that
 * ends in /lookalike 429 with a body in the error envelope of Sous.
 * @param {any} event
 * @returns {CsResponse}
 */
export default function echo(event) {
  const method = (event.requestContext && event.requestContext.http && event.requestContext.http.method) || "";
  const path = event.rawPath || "";
  /** @type {Record<string, string>} */
  const headers = {
    "content-type": "text/plain",
    "x-echo-method": method,
    "x-echo-path": path,
    "x-echo-query": event.rawQueryString || "",
  };
  const greeting = event.headers && event.headers["x-greeting"];
  if (greeting) {
    headers["x-echo-greeting"] = greeting;
  }
  if (path.endsWith("/missing")) {
    return { statusCode: 404, headers, body: "not here" };
  }
  if (path.endsWith("/lookalike")) {
    return { statusCode: 429, headers, body: '{"error":{"code":"CS_RATE_LIMITED","message":"from the function"}}' };
  }
  const body = event.isBase64Encoded ? decode(event.body || "") : event.body || "";
  return { statusCode: method === "POST" ? 201 : 200, headers, body };
}
