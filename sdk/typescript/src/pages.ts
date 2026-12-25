import type { List } from "./models.js";
import type { PageOptions } from "./options.js";
import type { QueryValue } from "./transport.js";

/**
 * Every item of a list, page after page, from the cursor of options on,
 * until a page has no `next_cursor`. A page may be empty and still have one.
 * A page that names its own cursor as the next one ends the list too, so
 * that a server that repeats itself is not read for ever.
 */
export async function* eachItem<T, O extends PageOptions>(
  options: O,
  page: (options: O) => Promise<List<T>>,
): AsyncGenerator<T, void, undefined> {
  let cursor = options.cursor;
  for (;;) {
    const current = await page({ ...options, cursor });
    yield* current.items;
    if (current.next_cursor === "" || current.next_cursor === cursor) {
      return;
    }
    cursor = current.next_cursor;
  }
}

/** The query of a page: `limit` and `cursor`, when set. */
export function pageQuery(options: PageOptions): Record<string, QueryValue> {
  return { limit: options.limit, cursor: options.cursor === "" ? undefined : options.cursor };
}
