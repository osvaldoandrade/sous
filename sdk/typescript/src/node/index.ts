// @osvaldoandrade/sous/node: the helpers of the SDK that read files, which
// need Node (or a runtime with node:fs). The client itself is in
// @osvaldoandrade/sous.

export { readApiKeyFile } from "./credentials.js";
export { deploy, readFunctionDirectory } from "./directory.js";
export { ed25519Signer } from "./signer.js";
