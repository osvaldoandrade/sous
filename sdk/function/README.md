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

A valid tag of a release is `v` and a semantic version without build metadata: `v1.2.3` or `v1.2.3-rc.1`. `v1.2.3+x` is refused, though `1.2.3+x` is a semantic version, and so are `v01.2.3` and `v1.2.3-01`, which are none (`hack/release/check_tag.py`).

Each package is published under the version of the release of Sous it describes, as the client SDKs are. In the repository the versions are `0.0.0-dev` (npm) and `0.0.0` (PyPI, crates.io); the release sets them from the tag. `sous-function` depends on `sous-function-macros` of exactly its own version, so the release publishes the macros first.

PyPI takes the versions of PEP 440. The release converts `v1.2.3`, and the suffixes `-alpha.N`, `-beta.N`, `-rc.N` and `-dev.N`: `v1.2.3-rc.1` is `1.2.3rc1` there. With any other suffix the job of the Python package fails, and the rest of the release goes on.

## Publishing

The release workflow builds, tests and packages these packages and the client SDKs for every valid tag, and publishes them only when a variable of the repository is `true`:

| Packages | Variable | What it needs |
|---|---|---|
| npm `@osvaldoandrade/sous` and `@osvaldoandrade/sous-function` | `PUBLISH_NPM_SDKS` | the secret `NPM_TOKEN`, allowed to publish both |
| crates.io `sous-client` | `PUBLISH_CLIENT_CRATE` | the secret `CARGO_REGISTRY_TOKEN`, allowed to publish it |
| crates.io `sous-function-macros` and `sous-function` | `PUBLISH_FUNCTION_CRATES` | the secret `CARGO_REGISTRY_TOKEN`, allowed to publish both |
| PyPI `sous-function` | `PUBLISH_FUNCTION_PYPI` | a trusted publisher on PyPI for `release.yml` and the environment `pypi` |

A secret alone publishes none of them. A variable that is `true` without its secret fails the job before it builds anything. The npm package of the CLI, `@osvaldoandrade/cs`, has no variable: it is published whenever `NPM_TOKEN` is set.

On npm, the newest release gets the dist-tag `latest`, a prerelease `next`, and a release of an older line, or one behind `latest`, its own, such as `release-1.1`. `hack/release/dist_tag.py` chooses it from what npm has, and fails instead of moving `next` or `release-X.Y` back.

Until the crates are on crates.io, the function that `cs fn init --runtime wasm` writes does not build: its `Cargo.toml` depends on `sous-function`.

### Resuming a release

Set the variables and secrets before pushing the tag. When a job fails, use "Re-run failed jobs": GitHub runs the failed jobs again and [the jobs that depend on them](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/re-run-workflows-and-jobs), for 30 days after the first run and at most 50 times. "Re-run all jobs" fails once the GitHub Release exists, because it creates it again.

That does not cover a package left out because its variable was not `true`. Its job did not fail: it ends well without publishing, or, for PyPI, is skipped. GitHub does not document that "Re-run failed jobs" takes such a job, nor whether a run made again reads a variable changed since. Do not count on it: set the variable and release a new version.

A registry takes a version once, so the jobs of all the packages, the CLI among them, first compare what it has with what they built (`hack/release/same_artifact.py`). They publish a version that is not there, skip one with the same bytes, and fail on other bytes or on an answer they cannot read.

A failure does not prove that the package is wrong. A build made again with other tools, such as a newer npm, may give other bytes for the same files. Download both and compare them. If they are not the same package, release a new patch version; do not move the tag.

What else may stop a job:

- The tag is not valid. No release artifacts are generated or published; the tests of the job `test` still run, beside the check. Delete the tag and push a right one: without a suffix, as `v01.2.3`, it would still count when the newest release is looked for.
- A crate is yanked, or crates.io has the version with other build metadata, such as `1.2.3+x`. A person decides: undo the yank, or release a new version.
- A dist-tag of npm is behind a version it is for. The package may be published already: the job names the `npm dist-tag add` that puts the dist-tag right, and a person runs it if that version is good.
- An npm job was cancelled while it waited for that of another release. GitHub keeps one waiting, and cancels it when a third comes. Run that job again by itself: GitHub does not document whether "Re-run failed jobs" takes a cancelled one. If it cannot be run again, release a new version.

A run made again uses the commit and the tag of the first one, and so the checks of that time. The workflows of `v0.7.2` and before have none of these checks: do not run their job `npm` again, which can move `latest` back to an older version.

### Limits

- `cargo publish` packages the crate again and takes no file. The crate is compared before it is published, and again once crates.io has it: a difference that arises in between is found only after publishing, which cannot be undone, only yanked. npm and PyPI get the very files compared.
- What a registry has is read before publishing, and may change until then. No version is overwritten, but npm moves a dist-tag without a condition. Whoever publishes from elsewhere at the same time, or from the workflow of an older tag, may leave a dist-tag behind: the job finds it afterwards, and does not undo it.
- npm does not say under which dist-tag a version was published. A run made again checks where the dist-tags are now, so one that somebody moved on purpose may fail it.
- The tokens are given only to the steps that publish. The steps before them, which install dependencies, build and test, run on the same machine and could change what the later steps run. Isolating the tokens would take jobs of their own.
