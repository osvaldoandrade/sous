import { readFile } from "node:fs/promises";
import { SousError } from "../errors.js";

/**
 * Reads a Tikti API key from a file, without the white space around it, for
 * an ApiKeyTokenSource.
 */
export async function readApiKeyFile(path: string): Promise<string> {
  const key = (await readFile(path, "utf8")).trim();
  if (key === "") {
    throw new SousError(`the API key file ${path} is empty`);
  }
  return key;
}
