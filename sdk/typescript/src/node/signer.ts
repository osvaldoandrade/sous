import { createPrivateKey, createPublicKey, sign, type KeyObject } from "node:crypto";
import type { DeploySigner } from "../deploy.js";
import { SousError } from "../errors.js";
import { checkKid, signatureHeader, signingPayload } from "../signing.js";

// The DER of a PKCS #8 Ed25519 private key, before its 32-byte seed.
const pkcs8Prefix = Uint8Array.from([0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20]);

/**
 * A signer of deploys with the Ed25519 key kid of the tenant. The key is
 * the private_key that signingKeys.rotate returns, 64 bytes (the seed, then
 * the public key), or its 32-byte seed: bytes, or a string in base64.
 */
export function ed25519Signer(kid: string, privateKey: Uint8Array | string): DeploySigner {
  checkKid(kid);
  const key = privateKeyOf(privateKey);
  return async (request) => {
    const payload = await signingPayload(kid, {
      bundleSha256: request.draft.sha256,
      tenant: request.tenant,
      namespace: request.namespace,
      function: request.function,
      config: request.config,
    });
    return signatureHeader(kid, new Uint8Array(sign(null, payload, key)));
  };
}

function privateKeyOf(privateKey: Uint8Array | string): KeyObject {
  const bytes = typeof privateKey === "string" ? Buffer.from(privateKey.trim(), "base64") : Buffer.from(privateKey);
  if (bytes.length !== 32 && bytes.length !== 64) {
    throw new SousError(`an Ed25519 private key is 64 bytes, or a seed of 32, not ${bytes.length}`);
  }
  const key = createPrivateKey({ key: Buffer.concat([pkcs8Prefix, bytes.subarray(0, 32)]), format: "der", type: "pkcs8" });
  if (bytes.length === 64) {
    // The second half of a 64-byte key is the public key of its seed.
    const derived = createPublicKey(key).export({ format: "der", type: "spki" }).subarray(-32);
    if (!derived.equals(bytes.subarray(32))) {
      throw new SousError("the Ed25519 private key does not hold the public key of its seed");
    }
  }
  return key;
}
