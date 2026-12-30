# Contributor resources

Sous is developed in the open at `github.com/osvaldoandrade/sous`.
The repository is the source of truth for code, history, releases, and tracking.

This page collects the practical resources a contributor needs.
It covers where issues live, how pull requests flow, how CI gates merges, how releases ship, and the conventions that keep the history readable.

## Where work lives

Issues are filed on GitHub.

The `roadmap` label marks committed work that maps to a row in `roadmap/README.md`.
The `enhancement` label marks proposals that are not yet on a roadmap track.
The `epic` label flags issues that group a body of work spanning several tasks.

New contributors who want to find something self-contained should start with the filter `is:issue label:roadmap is:open`.
That filter surfaces every task that has been planned, mirrored from the roadmap folder, and is still open.

Pull requests come from either forks or topic branches on the main repo.
Branch from `main` with a descriptive name.
The project uses verbal names like `impl/issue-74-75-downpayments`, not numbered prefixes.
Push the branch and open the PR through `gh pr create` or the GitHub UI.
PRs target `main`.

There is no separate develop branch.
`main` is always shippable.
Merging to `main` does not release anything: a release is made by pushing a version tag (see [How releases ship](#how-releases-ship)).

## The contribution flow

The typical end-to-end flow for a non-trivial change has six steps.
Each step exists to keep the review surface small and the history bisectable.

### 1. Open an issue first

Any change that touches the public CLI, the JSON Schema of the manifest under `spec/`, the manifest contract, the runtime registry, the audit event shape, or the wire types of package `api` and the OpenAPI document should start with a written-down problem statement.

Drive-by typo fixes and docs corrections do not need an issue.
If you are unsure, file one.
The cost of an issue is a single GitHub form, and it gives reviewers something to point at.

### 2. Branch from `main` with a descriptive name

The project does not require a prefix, but human-readable names help reviewers.

If the change implements a roadmap task, include the epic and task identifier.
For example, a branch for E3.04 might be called `impl/e3-04-parity-harness`.

### 3. Write tests next to the code you change

Sous uses Go's table-driven test style.

Unit tests live alongside the implementation (`runner_test.go` next to `runner.go`).
Contract tests for the lifecycle API live at `internal/roles/control/lifecycle_contract_test.go`.
Parity fixtures live under `test/parity/fixtures/`.
Build-tagged integration tests live under `test/integration/`.
Tests that need the real Tikti, CefasDB and codeQ live under `test/stack/`.

Every new code path should have at least one test that locks its observable behaviour.
Reviewers will ask "where is the test that fails before your change?" — be ready to point at it.

### 4. Run the local validation gates before pushing

The three canonical commands are:

- `make test` runs `go test ./...` over the whole module.
  The default timeout is generous.
  The suite is fast enough that a clean machine completes it in well under a minute.

- `make lint` runs `go vet ./...` and golangci-lint with the linters `.golangci.yml` enables, among them staticcheck, gosec, errorlint, revive and the gofumpt and goimports formatters. `make fmt` formats the code the same way.
  The linter runs through `go run` at a pinned version, so there is nothing to install.

- `make build` builds the server and the CLI into `bin/`, as `bin/cs-server` and `bin/cs`.
  Use this to catch dead-code build errors that `go test` would otherwise mask.

Some additional commands are worth knowing about.

`go test -run TestLifecycle -count=1 ./internal/roles/control/...` re-runs only the lifecycle contract suite of the control plane.
CI runs the same suite as a separate guardrail.

`make test-parity` runs the cross-runtime parity matrix in `internal/runtime/parity`.
A new runtime adapter, a new fixture, or a new host API change should be re-run against this target.

`make test-stack` runs the tests under `test/stack/` and the stack tests of the CefasDB driver against the real services, which `make stack-up` starts first, and the tests of the codeQ driver, which bring a codeQ of their own.
These tests fail, rather than skip, when the stack is not up.
They cover what the unit tests cannot: the roles of the server in separate processes, retries through codeQ, a codeQ task answered with a function's result, and a schedule that ticks across a restart. Those that queue work do not pass in this version: the codeQ it needs refuses its consumers ([codeQ](Enabled-Services-codeQ#the-consumers-are-refused)).
A change to the invocation path, to retries, to schedules or to subscriptions should be run against this target.

`make test-stack-long` runs the two acceptance tests that take minutes (a function that runs for 400 seconds, and a schedule that ticks every minute for ten minutes with a restart in the middle).
`make bench-sync` measures the latency of a synchronous call through the gateway on the running stack.

`make test-compose` uses the Compose stack as a user would (login, publish, invoke), after `make compose-up` started it.

### 5. Open the pull request

Push the branch, then `gh pr create` (or use the GitHub UI).

The PR body should describe the change in prose, link the originating issue, and include a short test plan.
Keep PRs focused.
One logical change per PR makes review tractable and rollback surgical.

### 6. Request review and iterate

A maintainer will respond on the PR.
CI must pass before merge (see below).

Squash-merge is the default.
The commit message that lands on `main` is the PR title plus any body the maintainer keeps.
Avoid force-pushing once review starts.
Incremental commits make re-review fast.

## CI and required checks

CI is defined in `.github/workflows/ci.yml`.

The workflow runs on `push` to `main` and `master` and on every pull request.
Each run has four jobs.

1. `build-test`, on Linux and on macOS, runs `go test -race ./...` over the full module, the lifecycle CRUD contract subset of the control plane as a step of its own, `go vet ./...`, `make lint`, and a build of `./cmd/cs-server` and `./cmd/cs-cli`.
2. `stack` starts the real Tikti, CefasDB and codeQ with `make stack-up`, runs `make test-stack` against them, and prints the latency of a synchronous invocation with `make bench-sync`.
3. `compose` starts the same services and Sous as containers with `make compose-up` and runs `make test-compose`.
4. `govulncheck` scans the module for known vulnerabilities.

All of them must pass before a PR is mergeable.

The workflow uses `go-version-file: go.mod` to pin the Go toolchain to whatever the module declares.
Bumping Go is therefore a `go.mod` edit, not a workflow edit.

Static analysis is `go vet` plus the linters in `.golangci.yml`, and `internal/archtest` checks the direction of every import between the packages of the module.

Two adjacent workflows complete the automation picture.

`.github/workflows/static.yml` deploys the docs site (`index.html` and the `wiki/` folder) to GitHub Pages on every push to `main`, whatever changed.

`.github/workflows/release.yml` runs when a version tag is pushed and makes the release described below.

## Commit message conventions

The git log on `main` follows two styles, applied consistently across recent history.
Inspect the log to confirm before opening a PR.

### Roadmap-task commits

Roadmap-task commits use `{epic-id}.{task-id}: {short summary} (#PR)`.

Examples from recent history:

- `E3.01: cs-python subprocess MVP runtime adapter (#77)`
- `E8.01: DecisionTask MVP — schedule-activity workflows (#76)`
- `E5.02: ed25519 signed bundles with tenant keys (#72)`

The PR number suffix is appended automatically by GitHub's squash-merge.

### Out-of-band commits

Out-of-band changes use `{type}: {short summary} (#PR)`.

Examples:

- `docs: contributors`
- `hotfix: remove .claude/worktrees/ embedded git refs from main (#78)`
- `chore: bump go.mod to 1.22`

The leading verb (`docs`, `hotfix`, `chore`, `fix`, `refactor`) signals intent without imposing a full Conventional Commits grammar.

### Style rules

Subject lines stay imperative and under roughly 72 characters.

The body, when present, explains the why.
What changed is already in the diff.

Co-author trailers are added by tooling when an agent collaborates on the change.
Hand-edited co-author trailers should follow the same `Co-Authored-By: Name <email>` format.

## How releases ship

A release is made on purpose, by pushing a version tag: `git tag -a v1.2.3 -m "Sous v1.2.3" && git push origin v1.2.3`. `.github/workflows/release.yml` runs on tags of the form `vX.Y.Z` and `vX.Y.Z-suffix`; a tag with a suffix, such as `v1.2.3-rc.1`, makes a prerelease.

Tag a commit whose `ci` run is green: the release does not wait for that workflow, nor look at it.

The workflow checks that the tag is `v` and a semantic version without build metadata, and beside it runs `go test -race ./...`. For any other tag, such as `v1.2.3-01` or `v1.2.3+x`, no release artifacts are generated or published. It then builds, with `hack/release/build.sh`:

- the `cs` CLI for `{linux, darwin, windows} × {amd64, arm64}`, named `cs-{GOOS}-{GOARCH}` (with `.exe` on Windows);
- the server `cs-server` for `{linux, darwin} × {amd64, arm64}`, named `cs-server-{GOOS}-{GOARCH}`; Windows is left out because the server runs functions in processes of their own on Unix;
- a CycloneDX SBOM (`.cdx.json`) for each binary, and `SHA256SUMS.txt`.

Each binary records the version, the commit and the commit's time (`cs version`, `cs-server --version`), and the same commit gives the same bytes. The workflow attests where the binaries were built, builds the server image and pushes it to `ghcr.io/<repository>/cs-server` (a prerelease does not move its `latest` tag), and creates the GitHub Release with the files, the digest of the image, and notes generated from the merged pull requests. `hack/release/build.sh v1.2.3` in a checkout rehearses the build.

The npm wrapper under `npm/cs/` is published in the same workflow when an `NPM_TOKEN` secret is configured.
The wrapper version is rewritten to match the tag via `npm version`, and a prerelease is published under the npm tag `next` instead of `latest`.

The published package is a thin postinstall shim.
The actual binary is downloaded from the GitHub Release artifacts on `npm install`.
If `NPM_TOKEN` is not set, the publish step is skipped.

The client SDKs and the packages for function authors are built and checked for every valid tag, and published to npm, crates.io and PyPI only when variables of the repository say so.
`sdk/function/README.md` lists the variables, and says how to resume a release and what the checks cannot do.

## Where the CLI ends up

Each release produces three distribution channels for the `cs` CLI.

GitHub Release artifacts — the cross-compiled `cs-{os}-{arch}` files described above.
This is the canonical download path for an operator who curls a binary onto a server.

`install.sh` — the one-line installer at the repo root.
It detects the host platform, downloads the matching binary from the latest GitHub Release, and drops it onto `PATH`.

`npm/cs/` — the npm wrapper.
Useful for Node-first development environments and CI pipelines that already have npm in the toolchain.

All three channels are kept in lockstep by the release workflow.
A given `cs` binary version is the same byte-for-byte regardless of how it was installed.

## Where to ask questions

Discussions on individual PRs and issues are the canonical record.

If a change spans several issues or needs design before implementation, open an `epic`-labelled issue and link the related tasks.
Roadmap planning happens through `roadmap/README.md` and the per-epic folders under `roadmap/`.
See [Contributors: What to Contribute](Contributors-What-to-Contribute) for a tour of entry points and good-first-contribution shapes.

For operational topics — running Sous locally, debugging activations, reproducing CI failures — the relevant deep-dives live in [Get Started](Developers-Getting-Started), [Parity Harness](Development-Tools-Parity-Harness), and [Runbooks](Operators-Runbooks).

For the layout of the codebase itself, see [Contributors: Project Structure](Contributors-Project-Structure).
