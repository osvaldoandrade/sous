# Packages for function authors

The client SDKs in [`sdk/`](../README.md) call the API of Sous from outside. The packages here are for the code of a function itself, one per runtime:

| Runtime | Package | Where | What it gives |
|---|---|---|---|
| cs-js | npm `@osvaldoandrade/sous-function` | [`typescript`](typescript) | the declarations of the runtime, for an editor or `tsc` |
| cs-python | PyPI `sous-function` | [`python`](python) | the stubs of the module `cs`, for mypy, pyright or an editor |
| cs-wasm | crates.io `sous-function`, `sous-function-macros` | [`rust`](rust) | safe calls of the host ABI, `#[handler]`, the exports and the types |

The npm and PyPI packages ship types alone: the runtime gives a function its globals and its module `cs`, so the bundle of a function never carries them. The crate is code that the module links. `cs fn init` starts a function on its package: a function in Rust depends on the crate, and the README of a function in JavaScript or Python names its package.

## One source of truth

Each package is generated from what the runtimes are held to, or tested against it. None can drift.

| Package | Source | Held by |
|---|---|---|
| `typescript/index.d.ts` | [`internal/runtime/types/cs.d.ts`](../../internal/runtime/types/cs.d.ts), which `cs fn init` also writes | `go test ./internal/runtime/types` (copy, globals, host calls, ctx, the events and sources of the triggers of [`spec/cs.host.v1.json`](../../spec/cs.host.v1.json)); `npm test` (copy and type-checked examples) |
| `python/cs-stubs/__init__.pyi` | [`internal/runtime/types/cs_python.pyi`](../../internal/runtime/types/cs_python.pyi), which `cs fn init` also writes as `cs.pyi` | `go test ./internal/runtime/types` (copy, the module the runtime installs, `pyproject.toml` read with `tomllib`) |
| `rust/sous-function/src/abi` | [`spec/wasm/cs_host.h`](../../spec/wasm/cs_host.h) | `go test ./internal/runtime/wasm -run TestTheRustCrateDeclaresTheHeader` (imports, stand-ins, exports, constants); `cargo test` (codes and ctx of the contract, and the template of `cs fn init`, built as the example `http_handler`) |

After a change to `cs.d.ts` or `cs_python.pyi`, write the copies again:

```sh
go test ./internal/runtime/types -run TestThePackagesShipTheDeclarations -update
```

`npm run generate` in `typescript` does the same for the npm package.

## Tests

```sh
go test ./internal/runtime/types ./internal/runtime/wasm ./internal/cli/templates

cd sdk/function/typescript && npm ci && npm test

cd sdk/function/rust
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

The crate builds and tests on the host: on targets other than `wasm32`, stand-ins replace the imports of the host. Building a module needs the target: `rustup target add wasm32-unknown-unknown`.

The parity harness ([Parity Harness](../../wiki/Development-Tools-Parity-Harness.md)) runs one set of fixtures through cs-js, cs-python and cs-wasm, and holds the three to the same outcome.

## Versions

Each package is published under the version of the release of Sous it describes, as the client SDKs are. In the repository the versions are `0.0.0-dev` (npm) and `0.0.0` (PyPI, crates.io); the release sets them from the tag. `sous-function` depends on `sous-function-macros` of exactly its own version, so the release publishes the macros first.
