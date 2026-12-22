// The helpers of base64 and UTF-8, under the names other JavaScript runtimes
// give them.

export function helpers(input: string): string {
  const bytes: Uint8Array = new TextEncoder().encode(input);
  const encoding: string = new TextEncoder().encoding;
  const text: string = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(bytes, { stream: false });
  const b64: string = bytes.toBase64({ alphabet: "base64url", omitPadding: true });
  const back: Uint8Array<ArrayBuffer> = Uint8Array.fromBase64(b64, { alphabet: "base64url", lastChunkHandling: "loose" });
  const latin1: string = atob(btoa("ab"));
  return encoding + text + b64 + back.length + latin1;
}

// @ts-expect-error only these alphabets.
export const badAlphabet = (b: Uint8Array) => b.toBase64({ alphabet: "hex" });

// @ts-expect-error atob takes text.
export const badAtob = () => atob(new Uint8Array(1));
