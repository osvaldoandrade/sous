/** Whether raw is an absolute http or https URL. */
export function isHttpUrl(raw: string): boolean {
  try {
    const url = new URL(raw);
    return (url.protocol === "http:" || url.protocol === "https:") && url.host !== "";
  } catch {
    return false;
  }
}

/** Checks that raw, the value of an option, is an http or https URL. */
export function httpUrl(raw: string, option: string): string {
  if (!isHttpUrl(raw)) {
    throw new TypeError(`${option} must be an http or https URL, got ${JSON.stringify(raw)}`);
  }
  return raw;
}

/**
 * The URL that the paths of the API are appended to: an http or https URL,
 * which may have a path of its own, without a query, a fragment or a
 * trailing slash.
 */
export function trimBaseUrl(raw: string, option: string): string {
  const trimmed = httpUrl(raw.trim(), option).replace(/\/+$/, "");
  const url = new URL(trimmed);
  if (url.search !== "" || url.hash !== "") {
    throw new TypeError(`${option} cannot have a query or a fragment, got ${JSON.stringify(raw)}`);
  }
  return trimmed;
}
