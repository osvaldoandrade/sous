// Every value put in a path is escaped as one segment, so that a name that
// holds "/", "?", "#" or ".." reaches the server as that one segment and
// never names another route.

/**
 * Builds a path from a template whose values are segments:
 * path`/v1/tenants/${tenant}/activations/${id}`.
 */
export function path(strings: TemplateStringsArray, ...values: readonly (string | number)[]): string {
  let out = strings[0] ?? "";
  values.forEach((value, i) => {
    out += segment(value) + (strings[i + 1] ?? "");
  });
  return out;
}

/**
 * Escapes one segment of a path. A URL resolves the segments "." and "..",
 * escaped or not, against the path before them, and an empty segment names
 * the collection instead of one of its records: none of them can be a name.
 */
export function segment(value: string | number): string {
  const text = String(value);
  if (text === "" || text === "." || text === "..") {
    throw new TypeError(`${JSON.stringify(text)} cannot be a name in a path: it would name another route`);
  }
  return encodeURIComponent(text);
}

/**
 * Escapes the rest of a path after the reference of a function on the
 * gateway, such as "users/42". Its slashes stay; each segment between them
 * is escaped, and a segment "." or ".." is refused, since it would climb
 * out to another function.
 */
export function subpath(rest: string): string {
  const trimmed = rest.startsWith("/") ? rest.slice(1) : rest;
  return trimmed
    .split("/")
    .map((part) => {
      if (part === "." || part === "..") {
        throw new TypeError(`the path ${JSON.stringify(rest)} holds the segment ${JSON.stringify(part)}, which would leave the function`);
      }
      return encodeURIComponent(part);
    })
    .join("/");
}
