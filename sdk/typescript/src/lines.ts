/**
 * The lines of a body as they arrive, read from its ReadableStream. Blank
 * lines are left out. A reader that stops early lets go of the body.
 */
export async function* linesOf(body: ReadableStream<Uint8Array> | null): AsyncGenerator<string, void, undefined> {
  if (body === null) {
    return;
  }
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let pending = "";
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      pending += decoder.decode(value, { stream: true });
      let end = pending.indexOf("\n");
      while (end >= 0) {
        const line = pending.slice(0, end).replace(/\r$/, "");
        pending = pending.slice(end + 1);
        if (line.trim() !== "") {
          yield line;
        }
        end = pending.indexOf("\n");
      }
    }
    pending += decoder.decode();
    if (pending.trim() !== "") {
      yield pending;
    }
  } finally {
    await reader.cancel().catch(() => undefined);
  }
}
