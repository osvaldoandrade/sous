# Managing Functions: Packages

A **bundle** is the set of files Sous stores and runs for a version of a function: your code, its manifest and its dependencies. This page explains what goes in a bundle, how to add dependencies in each language, and what the control plane checks when you publish.

There is no build step. Sous does not compile, transpile or install anything. If your code needs a build (bundled JavaScript, Python packages, a WebAssembly module), run it on your machine or in CI and publish the result.

## Publish a directory

The smallest package is a directory with two files:

```text
reconcile/
├── function.js
└── manifest.json
```

Publish it to a function that exists, as its next version:

```bash
cs publish reconcile ./reconcile --alias dev --invoke-http-roles cs:function:invoke:http
```

`cs publish` uploads the files as a **draft**, a temporary upload, and turns the draft into a **version**, which never changes. `cs fn deploy` does the same and also creates the function when it does not exist. [Getting Started](Developers-Getting-Started) goes through both steps, and [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases) explains drafts, versions and aliases.

## What a bundle contains

Every bundle has two required files at its root:

| File | Content |
|---|---|
| `manifest.json` | The function's runtime, limits and capabilities |
| The runtime's entry file | `function.js` for `cs-js`, `function.py` for `cs-python`, `module.wasm` for `cs-wasm` |

The manifest's `runtime` decides which entry file is required. An upload without `manifest.json` or without the entry file fails with `CS_VALIDATION_FAILED`, for example `function.py is required`.

A bundle can hold other files next to these two.

### What the CLI uploads

`cs publish` and `cs fn deploy` read these files from the directory, and nothing else:

- `manifest.json`;
- the runtime's entry file;
- the files that the manifest's `imports` name with `path`.

`cs fn test` reads the same files. To upload any other file, such as a vendored Python package, use the REST API, as [Upload other files](#upload-other-files) shows.

### Path rules

The upload rejects a bundle when a file path:

- is empty or absolute (starts with `/`);
- contains a `.` or `..` segment, such as `./lib/zod.js`;
- contains an empty segment (`lib//zod.js`) or a backslash.

The error is `CS_VALIDATION_FAILED`, and no draft is stored. The CLI and the SDKs check the paths in `imports` before they send anything, so write `lib/zod.js`, not `./lib/zod.js`.

## The manifest

[Schemas](Reference-Schemas) has the full schema. These fields matter most for packaging:

| Field | Rule |
|---|---|
| `schema` | Always `cs.function.script.v1`, for every runtime |
| `runtime` | `cs-js`, `cs-python` or `cs-wasm`. `cs-js` when absent. It must be the runtime the function was created with |
| `entry` | Required. It does not choose the file to run: Sous always runs the runtime's entry file |
| `handler` | Always `default`, for every runtime |
| `limits` | `timeoutMs`, `memoryMb` and `maxConcurrency` |
| `capabilities` | What the function can reach. `kv`, `codeq` and `http` are required, and may be empty lists. `invoke` and `cadence` are optional |
| `imports` | The JavaScript dependencies to include. Only `cs-js` uses it |

The upload reads only `runtime` from the manifest. The other rules are checked when you publish.

## Add dependencies

Sous never fetches a dependency while a function runs. Everything the function needs must be in the bundle. How it gets there depends on the runtime:

| Runtime | How to add a dependency |
|---|---|
| `cs-js` | Declare it in the manifest's `imports`. Sous copies it into the bundle at publish |
| `cs-python` | Put the package's files in the bundle yourself |
| `cs-wasm` | Link it into `module.wasm` when you compile |

### JavaScript: imports

Declare each dependency in `manifest.json` under the name your code imports. The source is one of:

- `path`: a file you upload with the function;
- `url`: a file on a mirror that the installation allows.

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 1 },
  "capabilities": {
    "kv": { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http": { "allowHosts": [], "timeoutMs": 1000 }
  },
  "imports": {
    "zod": { "path": "lib/zod.js" }
  }
}
```

Then import it by that name in `function.js`:

```js
import { z } from "zod"
```

At publish, the control plane resolves each import once and adds two things to the bundle:

- `deps/`, with one file for each import;
- `import-map.json`, which maps each import name to its file in `deps/`, with the file's size and digest. Its schema is `cs.importmap.v1`.

When the function runs, `cs-js` loads imports only from these files and checks each one against its digest. An import fails with `CS_IMPORT_NOT_FOUND` when its name is not declared, its file is missing or its digest does not match.

To make sure you get the exact file you expect, add `"integrity": "sha256-<base64>"` or `"sha384-<base64>"` to an import. The publish fails with `CS_VALIDATION_FAILED` when the file does not match.

These settings of the control plane, under `cs_control.publish.imports`, control the imports:

| Setting | Default | Meaning |
|---|---|---|
| `allowed_mirrors` | empty | The hosts that `url` imports may come from. While it is empty, only `path` imports work |
| `max_bytes_per_import` | `4194304` (4 MiB) | The largest size of one import |
| `timeout_ms` | `10000` (10 s) | How long one fetch may take |

Limits:

- `cs fn test` does not resolve imports. A function that imports a declared dependency fails there with `CS_IMPORT_NOT_FOUND`. Publish it to test it.
- The CLI and the SDKs cannot sign a function that declares imports. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM#functions-with-imports).
- The publish fails when an import's file in `deps/` would replace another file, whether you uploaded it or another import produced it.

### Python: files in the bundle

`cs-python` has no import map, and Sous does not run `pip`. Build the packages yourself, for example with `pip install --target vendor requests`, and upload the files with your code.

The runtime writes the bundle's files to a directory, makes it the working directory and starts `python3` in isolated mode (`-I -S`). In that mode neither the working directory nor `site-packages` is on `sys.path`. Add your directory before you import from it:

```python
import os, sys
sys.path.insert(0, os.path.join(os.getcwd(), "vendor"))
import requests
```

The CLI does not upload `vendor/`. Use the REST API, as below.

### WebAssembly: one module

Compile your code and its dependencies into a single `module.wasm`. The manifest declares no dependencies, and Sous accepts a module from any toolchain. See [WebAssembly](Creating-Functions-WebAssembly).

## Upload other files

The REST API accepts any number of files. The function must exist. `CONTROL_URL` is the address of the control plane, `http://localhost:8080` on the local stack.

1. Pack the files, with `manifest.json` at the root of the archive:

   ```bash
   tar -czf reconcile.tar.gz -C reconcile manifest.json function.py vendor
   ```

2. Upload the archive as a draft. The response contains the `draft_id`:

   ```bash
   curl -sS -X PUT \
     -H "Authorization: Bearer $(cs auth token)" \
     -H "Content-Type: application/gzip" \
     --data-binary @reconcile.tar.gz \
     "$CONTROL_URL/v1/tenants/acme-dev/namespaces/default/functions/reconcile/draft"
   ```

3. Publish the draft:

   ```bash
   curl -sS -X POST \
     -H "Authorization: Bearer $(cs auth token)" \
     -H "Content-Type: application/json" \
     -d '{"draft_id":"<draft_id>","config":{"authz":{"invoke_http_roles":["cs:function:invoke:http"]}},"alias":"dev"}' \
     "$CONTROL_URL/v1/tenants/acme-dev/namespaces/default/functions/reconcile/versions"
   ```

The upload also accepts a plain `.tar` (`application/x-tar`) and JSON with a `files` map of base64 content. See the [REST API](Developers-REST-API).

## Bundle size limit

A bundle can have at most 16 MiB (`16777216` bytes), set by `cs_control.limits.max_bundle_bytes`. The limit counts the whole archive: the manifest, the code, every dependency and the archive's own headers. It applies to the installation, and a tenant cannot change it.

The limit is checked twice, and both checks fail with `413 CS_BUNDLE_TOO_LARGE`:

- at upload (`bundle too large`);
- at publish, after the imports are added (`bundle too large after freezing imports`).

If your function is too large, remove dependencies you do not need, split it into two functions, or ask the operator of your installation to raise the limit. A larger limit costs storage, memory in the invoker's cache and time at a function's first run. See [Capacity and Limits](Operators-Capacity-and-Limits).

## What happens when you publish

A publish runs these checks in order and stops at the first one that fails:

1. **Request.** The configuration is within its limits.
2. **Draft.** The draft has not expired, and its files still have the SHA-256 computed at upload.
3. **Manifest.** The manifest is valid. Its runtime is the function's, and its capabilities and Cadence domains are ones the publish may use.
4. **Determinism.** A Cadence workflow does not use calls that break replay. See the [Determinism Linter](Development-Tools-Determinism-Linter).
5. **Imports.** Every import resolves, and the bundle still fits the size limit.
6. **Signature.** The signature verifies, when you send one or the installation requires one.

The control plane then stores the bundle, its [SBOM](Managing-Functions-Signing-and-SBOM#the-sbom) and the version, and moves the alias if you named one.

## The bundle's SHA-256

Sous identifies a bundle by the SHA-256 of its content. The same files always give the same digest, on your machine and on the server.

The upload returns the digest of the files you sent. The publish returns the version's digest, which `cs publish -o json` prints. The two are equal unless the manifest declares imports, because the publish adds files to the bundle.

Sous uses the version's digest in four places:

- The [signature](Managing-Functions-Signing-and-SBOM) of a version covers it.
- The SBOM's serial number comes from it.
- Bundles are stored under it, so versions of a function with identical files share one stored bundle.
- The invoker checks it when it reads a bundle from storage, and does not run a bundle that does not match.

The invoker keeps the bundles it has read in a cache, by digest, so a cached bundle is never out of date. `cs_invoker_pool.cache.bundles_max` and `bytes_max` set the size of the cache.

### Compute the digest yourself

You need this only to sign without the CLI or an SDK. The canonical bundle is an uncompressed tar archive with these properties:

- one regular-file entry for each file, sorted by path, and no entries for directories;
- mode `0644`, user and group ID `0`, no timestamps;
- no extended attributes and no extra padding.

`BuildCanonical` in [`internal/bundle/bundle.go`](https://github.com/osvaldoandrade/sous/blob/main/internal/bundle/bundle.go) is the reference: it writes the archive with Go's `archive/tar`. Any difference in the bytes gives another digest, and a signature over it fails with `CS_SIGNATURE_INVALID`.

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `CS_VALIDATION_FAILED`: `function.py is required` (or another entry file) | The bundle does not have the entry file of the manifest's runtime | Add the file, or correct `runtime` |
| `CS_VALIDATION_FAILED`: `invalid file path` | A path breaks the [path rules](#path-rules) | Rename the file |
| `CS_VALIDATION_FAILED`: `draft expired`, or `404 CS_NOT_FOUND`: `draft not found or expired` | More than `cs_control.limits.draft_ttl_seconds` (24 hours by default) passed between upload and publish | Upload again |
| `CS_VALIDATION_FAILED`: `sha256 mismatch with draft` | The stored draft changed, or the server was upgraded between upload and publish and builds bundles differently | Upload again |
| `CS_VALIDATION_FAILED`: `imports[...]: ...` | An import did not resolve: its host is not in `allowed_mirrors`, its `integrity` does not match, or its `path` is not in the upload | Correct the import the message names |
| `CS_VALIDATION_FAILED`: `manifest.runtime names ...` | The manifest names another runtime than the function's | Publish to a function of that runtime, or delete the function and create it again |
| `CS_VALIDATION_MANIFEST_INVALID` | The manifest is not valid JSON or breaks a rule: an unknown `schema` or `runtime`, a `handler` other than `default`, a limit out of range, missing capabilities | Correct the field the message names |
| `413 CS_BUNDLE_TOO_LARGE` | The bundle is over the [size limit](#bundle-size-limit) | Make the bundle smaller, or ask for a higher limit |
| `409 CS_IDEMPOTENCY_CONFLICT`: `the draft was already published as version N ...` | You published the same draft again with another configuration | Upload a new draft |
| `409 CS_ALREADY_EXISTS` on creating a function | A function of that name exists with another runtime, entry or handler, or its delete has not finished | Use another name, or delete the function first |
| `CS_RUNTIME_UNSUPPORTED` when the function runs, not at publish | The invoker cannot run that runtime | Ask the operator of your installation |

Every error carries a `request_id`, also in the `X-Request-Id` response header. Use it to find the error in the server's log. The audit history records the uploads and publishes that succeeded: see [Audit](Enabled-Services-ledgerDB-Audit).

## Next steps

- [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases): release, promote and roll back a version.
- [Signing and SBOM](Managing-Functions-Signing-and-SBOM): prove who published a version, and list what is in it.
- [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly): what your code can do in each runtime.
- [Schemas](Reference-Schemas): every field of the manifest and the import map.
