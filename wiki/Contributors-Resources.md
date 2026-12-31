# Contributor resources

This page takes a change from an idea to a merged pull request: which tests to run, what CI checks, how to write commits and wiki pages, and how a release is made. For setting up your machine and a first build, follow [CONTRIBUTING.md](https://github.com/osvaldoandrade/sous/blob/main/CONTRIBUTING.md).

## Before you start

- Install Go at the version in `go.mod` (Go downloads it when yours is older), `git` and `make`.
- To run the platform, install Docker with Compose, or the tools for [the local stack](Operators-Deployment-Docker-Compose).
- Read [Project Structure](Contributors-Project-Structure) to find the code you want to change.

## Make a change

### 1. Open an issue, if the change needs one

Open an issue first when you change something that others depend on:

- the `cs` command line or the HTTP API;
- the manifest or the host contract;
- the runtime registry;
- the audit events.

A typo or a documentation fix needs no issue. If you are unsure, open one.

### 2. Create a branch

Branch from `main`, in your fork or in the main repository. Use a short name that describes the change, such as `steady-limit-tests`. There is no develop branch.

### 3. Write the change and its test

Add a test that fails without your change. Put it where its kind lives:

| Test | Where |
|---|---|
| Unit test | Next to the code: `runner_test.go` beside `runner.go` |
| Lifecycle of functions, drafts, versions and aliases | `internal/roles/control/lifecycle_contract_test.go` |
| Behavior that every runtime shares | `test/parity/fixtures/` |
| Anything that needs Tikti, CefasDB or codeQ | `test/stack/`, with the build tag `stack` |
| An SDK method or an API operation | `sdk/conformance/scenarios/` |

Update the wiki page that describes what you changed, in the same pull request.

### 4. Run the checks

Always run these before you push. They need no running service:

```bash
make fmt
make test
make lint
make build
```

| Command | What it does |
|---|---|
| `make fmt` | Formats the code |
| `make test` | Runs `go test ./...`. It also checks the documentation: links, `cs` commands, error codes, metrics and settings |
| `make lint` | Runs `go vet` and golangci-lint with `.golangci.yml`. The linter runs at a pinned version, with nothing to install |
| `make build` | Builds `bin/cs-server` and `bin/cs` |

Run these when your change touches their area:

| Command | Run it when you change | Start first |
|---|---|---|
| `make test-contract` | The lifecycle of functions | |
| `make test-parity` | A runtime, a host call or a fixture | |
| `make test-stack` | The invocation path, retries, schedules, subscriptions, storage or the queue | `make stack-up` |
| `make test-stack-long` | Long functions or schedules. Takes more than ten minutes | `make stack-up` |
| `make test-cadence` | Cadence activities or workflows | `make stack-up` and `make cadence-up` |
| `make test-conformance` | An SDK or an API operation | `make stack-up` |
| `make test-compose` | The Compose stack | `make compose-up` |
| `make bench-sync` | The speed of a synchronous call. Prints p50, p95 and p99 | `make stack-up` |

`make test-stack` and `make test-cadence` fail, rather than skip, when their services are not running. To make `make bench-sync` fail above a limit, set `SOUS_BENCH_MAX_P95_MS`, or `SOUS_BENCH_MAX_ASYNC_P95_MS` for functions whose durability is `async`.

### 5. Open the pull request

Push the branch and open a pull request against `main`, on GitHub or with `gh pr create`. The template asks what changes and how you tested it. Link the issue if there is one. Keep one logical change per pull request.

### 6. Answer the review

A maintainer reviews the pull request, and CI must pass. Add new commits during the review instead of force-pushing, so that the reviewer sees what changed.

## What CI checks

`.github/workflows/ci.yml` runs on every pull request and on every push to `main`.

| Job | What it checks |
|---|---|
| `build-test` | On Linux and macOS: `go test -race ./...`, `make test-contract`, `go vet`, `make lint` and the build. On Linux also a Windows build, a rehearsal of the release build and a lint of the workflows |
| `stack` | `make test-stack` and `make test-conformance` on the real services. Prints the result of `make bench-sync` |
| `cadence` | `make test-cadence` against a real Cadence |
| `compose` | `make test-compose` on the Compose stack |
| `sdk-ts`, `sdk-ts-runtimes`, `sdk-rust` | The TypeScript SDK on Node, Deno and Bun, and the Rust SDK |
| `sdk-function-ts`, `sdk-function-rust`, `sdk-function-python`, `wasm-template` | The packages for function authors, and the Rust template of `cs fn init` |
| `npm-cs` | The npm package of the CLI |
| `govulncheck` | Known vulnerabilities in the code's dependencies and in Go |

CI takes its Go version from `go.mod`. To move to a new Go, change `go.mod`.

A second workflow, `static.yml`, publishes the project's site (`index.html`) on every push to `main`. It does not publish this wiki.

## Write commit messages

Write the subject as a plain sentence in the imperative that says what the commit does. These are from `main`:

```text
Set an alias and store a draft only on the function the request found
Keep the memory and processor-time tests from needing a quiet machine
Run a local activity on the invoker, by the activity binding of its task list
```

- Use no prefix such as `fix:` or `feat:`.
- Use the body to explain why. The diff shows what.
- Name a co-author in a trailer: `Co-Authored-By: Name <email>`.
- Make each commit complete. Pull requests are merged with a merge commit, so your commits land on `main` as you wrote them.

Older commits start with the code of a roadmap task, such as `E5.02: ed25519 signed bundles with tenant keys (#72)`. Search for that code to find the change behind a task.

## Write a wiki page

The wiki is in `wiki/`, one Markdown file per page. Edit it there, not on GitHub's wiki. A maintainer publishes the directory with `./wiki/publish.sh`.

The wiki teaches: someone who has never seen Sous should understand a page on the first read and be able to act on it.

- **Say only what the code does.** Check commands, flags, settings, error codes, limits and defaults against the code. Run the steps of a guide before you publish it.
- **Address the reader as "you".** Use the present tense, the active voice and one idea per sentence. Use the imperative for steps.
- **Use ordinary words:** "returns", "fails with", "permanently", "retries", "dead-letter queue", "asynchronous".
- **Open with what the page is for,** in two or three sentences. Show the smallest working example before the full reference.
- **Write tasks as numbered steps:** the action, the command, what the reader should see.
- **Write reference as a table:** field or flag, type, default, meaning. Troubleshooting is a table too: symptom, cause, fix.
- **Say each thing once.** Link to the page that owns a topic.
- **Define a term where the page first uses it,** then keep using the same word. The [Glossary](Reference-Glossary) has them all.
- **Put one paragraph on one line of the file.** Use at most four sentences in a paragraph.
- **Before you rename a heading,** search the repository for its anchor. Other pages link to headings.

A link to another page is its file name without `.md`: `[Schedule](Event-Sources-Schedule)`. `_Sidebar.md` holds the navigation and `_Footer.md` the footer. The source of these rules is [wiki/README.md](https://github.com/osvaldoandrade/sous/blob/main/wiki/README.md).

## How a release is made

Merging to `main` releases nothing. A maintainer makes a release by pushing a version tag:

```bash
git tag -a v1.2.3 -m "Sous v1.2.3" && git push origin v1.2.3
```

> **Note:** Tag a commit whose CI run passed. The release workflow does not look at the CI run.

The tag is `v` and a semantic version. A suffix, as in `v1.2.3-rc.1`, makes a prerelease. The workflow rejects build metadata (`v1.2.3+x`) and leading zeros (`v1.2.3-01`), and publishes nothing for such a tag.

`.github/workflows/release.yml` then:

1. Checks the tag and runs `go test -race ./...`.
2. Builds the binaries, a CycloneDX SBOM (`.cdx.json`) for each, and `SHA256SUMS.txt`.
3. Attests where the binaries were built.
4. Builds the server image and pushes it to `ghcr.io/<repository>/cs-server`.
5. Creates the GitHub Release, with the files, the digest of the image and notes from the merged pull requests.
6. Publishes the npm package of the CLI. Without the secret `NPM_TOKEN`, this step is skipped.

| Binary | Platforms |
|---|---|
| `cs-{os}-{arch}` | Linux, macOS (`darwin`) and Windows, on `amd64` and `arm64` |
| `cs-server-{os}-{arch}` | Linux and macOS, on `amd64` and `arm64` |

Only the newest release moves the `latest` tag of the image and of the npm package. On npm, a prerelease goes under `next`, and a fix for an older line under a tag such as `release-1.1`.

The SDKs and the packages for function authors are built and checked for every tag. They are published only when a repository variable says so. [sdk/function/README.md](https://github.com/osvaldoandrade/sous/blob/main/sdk/function/README.md) lists the variables and explains how to resume a release.

To rehearse the build, run `hack/release/build.sh v0.0.0-local`. It writes the files to `dist/`. The same commit and version give the same bytes.

## How users get the CLI

| Channel | What it installs |
|---|---|
| GitHub Release | The prebuilt `cs-{os}-{arch}` binary |
| `npm install -g @osvaldoandrade/cs` | The same prebuilt binary, downloaded from the release and checked against `SHA256SUMS.txt` |
| `install.sh` | A binary that it builds on the user's machine from source, by default from `main`. It needs `go` and `git`. `SOUS_REF` chooses a tag, a branch or a commit |

## Where to ask

- **A bug or a feature:** open an [issue](https://github.com/osvaldoandrade/sous/issues) from its template.
- **A question or an early idea:** use [Discussions](https://github.com/osvaldoandrade/sous/discussions).
- **A security problem:** never in an issue or a pull request. Follow [SECURITY.md](https://github.com/osvaldoandrade/sous/blob/main/SECURITY.md).
- **A design that spans several issues:** open an issue with the label `epic` and link the tasks.

Issue labels: `roadmap` marks planned work, `enhancement` a proposal, `epic` a group of tasks and `bug` a defect.

## Next steps

- [What to Contribute](Contributors-What-to-Contribute): pick something to work on.
- [Project Structure](Contributors-Project-Structure): find the code.
- [Parity Harness](Development-Tools-Parity-Harness): write a fixture for every runtime.
- [Runbooks](Operators-Runbooks): diagnose a Sous that misbehaves.
