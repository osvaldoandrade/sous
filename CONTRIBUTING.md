# Contributing to Sous

Thank you for helping. This page takes you from a clone to a change that is
ready for review. The [wiki](wiki/Home.md) explains the platform. For
ideas of what to work on, see
[What to Contribute](wiki/Contributors-What-to-Contribute.md); for how the
code is laid out, see [Project Structure](wiki/Contributors-Project-Structure.md).

Please do not report security problems in issues or pull requests. Follow
[SECURITY.md](SECURITY.md) instead.

## What you need

- Go, at the version in [go.mod](go.mod) (Go downloads it for you when yours
  is older), `git` and `make`.
- For the platform itself, either:
  - Docker with Compose, or
  - `redis-server`, `openssl`, `curl` and `python3`, to run the services as
    local processes.
- `python3` on your `PATH` also runs the cs-python tests, which are skipped
  without it.
- For the conformance suite of the SDKs, Node 18 or later and a stable Rust
  toolchain besides Go.

## 1. Build and run the unit tests

```bash
git clone https://github.com/osvaldoandrade/sous.git
cd sous
make test
make build          # bin/cs-server and bin/cs
```

`make test` needs no service and no network once Go has fetched the
modules. It also checks the documentation:

- every link in the wiki, the README and the site leads somewhere;
- every `cs` command shown exists, with its flags;
- every error code, metric and setting named exists in the code.

A change to a command, a code or a page that breaks one of these fails the
tests.

CI runs the same tests with the race detector, on Linux and on macOS:

```bash
go test -race ./...
make lint   # go vet and golangci-lint, as .golangci.yml configures it
```

## 2. Run the platform

Sous runs with three services: Tikti (identity), CefasDB (state) and codeQ
(queue). There is no mode without them. With Docker, one command builds and
starts the services and Sous, then publishes and invokes a function as a
user would:

```bash
make quickstart
```

The first run builds every image and takes several minutes. Afterwards:

```bash
make compose-login                 # log bin/cs in as the development tenant
bin/cs invoke hello@prod
make compose-down                  # stop; make compose-reset also deletes the data
```

Without Docker, `make stack-up` builds the same pinned services and runs
them as local processes, and `make test-stack` runs the tests that need
them. See [Local Stack](wiki/Operators-Deployment-Docker-Compose.md) for
both ways.

On both, calls that wait for their answer work. Queued work (an invocation
with `--async`, a schedule, a subscription) is created and not run in this
version, and the tests of `make test-stack` that queue work fail: the codeQ
that Sous needs refuses its consumers. See
[codeQ](wiki/Enabled-Services-codeQ.md#the-consumers-are-refused).

## 3. Make the change

- **Keep a pull request to one change**, and describe the problem it
  solves.
- **Add a test that fails without your change.** Code that needs the
  services gets a test under `test/stack` (build tag `stack`). Everything
  else gets a unit test next to the code.
- **Run `make fmt` and `make lint`.** Every exported name has a comment that
  says what it is. `internal/archtest` keeps the dependencies pointing
  inwards: the domain depends on nothing of Sous, the use cases on the
  domain, and only a command puts concrete adapters together. Comments explain why the code is the way it
  is, in plain sentences.
- **Update the wiki page that describes what you changed,** in the same pull
  request. `wiki/` is the source of the
  [GitHub wiki](https://github.com/osvaldoandrade/sous/wiki), which
  maintainers publish with `wiki/publish.sh`.
- **The HTTP API** is described in `api/openapi/openapi.yaml`, and its
  bodies are the types of package `api`, the v1 contract, which changes
  additively only. A route added to the control plane or the gateway needs
  its operation there, with its statuses and query parameters, and its
  answers need their types in `api`, or a test fails. After a change to the
  YAML, write its JSON form with
  `go test ./api/openapi -run TestTheJSONIsTheYAML -update`.

## 4. Open the pull request

Push your branch to your fork and open a pull request against `main`. The
template asks what changed and how you tested it. CI must pass: unit tests
on Linux and macOS, the stack tests and the conformance suite of the SDKs,
the Compose stack, a rehearsal of the release build and `govulncheck`. A maintainer reviews it. Expect questions;
they are about the code, not about you.

## SDK conformance

The Go, TypeScript and Rust SDKs follow one design,
[sdk/README.md](sdk/README.md), and the scenarios of
[sdk/conformance](sdk/conformance/README.md) hold them to it: every operation
of the API, through each SDK, against the real stack. To run them:

```bash
make stack-up
make test-conformance                                 # Go, then TypeScript, then Rust
SOUS_CONFORMANCE_RUNNERS=go make test-conformance     # one runner
SOUS_CONFORMANCE_RUN='^error-' make test-conformance  # some scenarios
make test-conformance CARGO="cargo +1.94.0"           # another Rust toolchain
```

Each runner prints `PASS` or `FAIL` and the reason for each scenario. The
Sous they run against starts and stops with the target, on ports of its own.

A change to an SDK, or to an operation of the API, comes with a scenario
that shows it:
- write it in `sdk/conformance/scenarios/<name>.yaml`, as the
  [specification](sdk/conformance/README.md) says;
- write `scenarios.json` again with
  `go test ./sdk/conformance -run TestTheJSONIsTheYAML -update`;
- run `go test ./sdk/conformance`, which checks the scenarios without the
  stack, and fails while an operation that the SDKs have is reached by none.

A method added to the SDKs goes into the table of `sdk/README.md`, the table
of methods of the specification and the table of each runner.

## Packages for function authors

[`sdk/function`](sdk/function/README.md) holds a package per runtime for the
code of a function: the declarations of cs-js on npm, the stubs of cs-python
on PyPI, and the crates of cs-wasm in Rust. Each is tied to what its runtime
is held to, so a change to a runtime shows up in its package:
- a change to `internal/runtime/types/cs.d.ts` or `cs_python.pyi` is copied
  into the packages with
  `go test ./internal/runtime/types -run TestThePackagesShipTheDeclarations -update`;
- a change to `spec/wasm/cs_host.h` fails
  `go test ./internal/runtime/wasm -run TestTheRustCrateDeclaresTheHeader`
  until `sdk/function/rust/sous-function/src/abi` declares it too;
- the template of `cs fn init --runtime wasm`, `src/lib.rs`, is the example
  `http_handler` of the crate: change both.

Their own tests:

```bash
cd sdk/function/typescript && npm ci && npm test
cd sdk/function/rust && cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
```

The parity harness (`make test-parity`) runs one set of fixtures through the
three runtimes. A fixture that names an outcome has a function for each:
JavaScript in the fixture, Python and the module of cs-wasm next to it. The
modules are built from Go source in `internal/runtime/parity/guests_test.go`:
`go test ./internal/runtime/parity -run TestTheWasmFixturesAreBuiltFromTheirSource -update`.

## Releases

Maintainers release by pushing a version tag (`v1.2.3`). The release workflow
publishes:

- the `cs` and `cs-server` binaries, with an SBOM each and their checksums;
- the server image on `ghcr.io`, named by digest;
- the npm package of the CLI.

To build the same files locally:

```bash
hack/release/build.sh v0.0.0-local    # into dist/
```

## Conduct and license

Everyone who takes part follows the [code of conduct](CODE_OF_CONDUCT.md).
Sous is under the [MIT license](LICENSE); a contribution is offered under the
same license.
