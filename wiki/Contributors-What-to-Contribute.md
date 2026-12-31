# What to contribute

This page helps you find something to work on: small changes that suit a first contribution, and the larger tasks of the roadmap. For how to build, test and open a pull request, see [CONTRIBUTING.md](https://github.com/osvaldoandrade/sous/blob/main/CONTRIBUTING.md) and [Contributors: Resources](Contributors-Resources).

## Good first contributions

These need little knowledge of the platform, and none has to be on the roadmap.

| Contribution | Where |
|---|---|
| [A parity fixture](#a-parity-fixture) | `test/parity/fixtures/` |
| [A function template](#a-function-template) | `internal/cli/templates/` |
| [Documentation of an error code](#documentation-of-an-error-code) | `wiki/Reference-Error-Codes.md` |
| [A dashboard panel](#a-dashboard-panel) | `deploy/observability/` |
| [An SLO or an alert](#an-slo-or-an-alert) | `deploy/observability/` |
| [A runbook](#a-runbook) | `wiki/Operators-Runbooks.md` |

### A parity fixture

A **parity fixture** is one function written for each runtime, with the result that all of them must give. It protects the promise that the runtimes behave alike.

Most fixtures have a function for `cs-js`, `cs-python` and `cs-wasm`. These gaps are open:

- `cs.codeq.publish`, `cs.http.fetch` and `cs.invoke` have no fixture.
- The errors `CS_RUNTIME_MEMORY_LIMIT` and `CS_EGRESS_DENIED` have no fixture.
- `simple-echo` and `kv-roundtrip` have no `cs-wasm` module.

Write the function for every runtime, then run `make test-parity`. A runtime without a function in the fixture is skipped. [Parity Harness](Development-Tools-Parity-Harness) explains the format and how the WebAssembly modules are built.

### A function template

`cs fn init` starts a function from a template. `cs fn init --list` shows them all:

| Runtime | Templates |
|---|---|
| `cs-js` | `http-handler`, `scheduled-job`, `codeq-consumer`, `cadence-activity` |
| `cs-python` | `http-handler` |
| `cs-wasm` | `http-handler` |

The scheduled job, the codeQ consumer and the Cadence activity are missing for Python and WebAssembly. The code that finds the templates is `internal/cli/templates/templates.go`, and their files are in `internal/cli/templates/files/<runtime>/<template>/`.

### Documentation of an error code

The codes are in `internal/errors/errors.go`. [Error Codes](Reference-Error-Codes) should say, for each, what it means, what causes it and what to do. Find a code whose entry leaves you without a next step, and improve it. This changes no code.

### A dashboard panel

Sous ships two Grafana dashboards: `control-plane.json` and `execution.json`. Useful panels that are missing:

- the latency of invocations by runtime;
- how close the invoker is to its limit of functions in flight;
- the error-budget burn of the execution plane. Only the control plane has one.

Run `make dashboards-validate`, and add a screenshot to the pull request.

### An SLO or an alert

`slo.yaml` defines the service-level objectives (SLOs). `alerts.rules.yaml` has the Prometheus alerts for them. Add an alert for a failure that none covers, or propose a tighter objective.

Run `make slo-validate`. It needs `python3` with the PyYAML package, and also checks the rules with `promtool` when that is installed.

### A runbook

[Runbooks](Operators-Runbooks) tell operators what to do during an incident. If you have met one that has no runbook, write it: symptoms, likely causes, how to check each, the fix, and when to escalate. Short is fine.

## The roadmap

The [roadmap](https://github.com/osvaldoandrade/sous/blob/main/roadmap/README.md) plans the larger work. It has eight **epics**, E1 to E8, in three phases. An epic is a group of related **tasks**, and a task is one or two weeks of work.

| Phase | Goal |
|---|---|
| Now | Finish v0.1 and lock the public contract |
| Next | More runtimes, triggers and packaging |
| Later | Security, observability and workflows |

Each epic and each task has a GitHub issue. The issues say what is done; the files in `roadmap/` are the original specification and do not change.

### The epics

| Epic | Phase | Covers | Directory in `roadmap/` |
|---|---|---|---|
| E1 | Now | Lifecycle contract tests, activation expiry and size limits, idempotency, rate limits per tenant | `e1-v01-hardening/` |
| E2 | Now | The CLI: typed errors, `cs doctor`, `cs logs --follow`, function templates | `e2-dx-cli/` |
| E3 | Next | The cs-python and cs-wasm runtimes, the manifest's `runtime` field, the parity harness | `e3-runtimes/` |
| E4 | Next | Cron schedules, codeQ subscriptions, retries and dead letters | `e4-triggers/` |
| E5 | Next | JavaScript dependencies, signed bundles, SBOMs | `e5-packaging/` |
| E6 | Later | Secret providers, egress allowlists per tenant, the audit log | `e6-security/` |
| E7 | Later | Activation trees, sampling, dashboards, SLOs and alerts | `e7-observability/` |
| E8 | Later | Cadence workflows, payload codecs, the determinism linter | `e8-cadence/` |

The main parts of all eight epics are in the code. These directions are open:

- **E1:** more edge-case tests and documentation of the contract.
- **E2:** more templates and deeper checks in `cs doctor`.
- **E3:** more parity fixtures, and an embedded CPython.
- **E4:** more backoff strategies, and tools to replay dead letters.
- **E5:** more package managers, and reproducible bundles.
- **E6:** more secret backends and audit events, and finer egress rules.
- **E7:** more dashboard panels, alerts and trace detail.

### Find a task

1. List the open issues with the filter [`is:issue is:open label:roadmap`](https://github.com/osvaldoandrade/sous/issues?q=is%3Aissue+is%3Aopen+label%3Aroadmap).
2. Check that the work is not already on `main`. An issue can stay open after its change was merged. Early commits name their task: `git log --oneline --grep 'E3.01'`.

### Take a task

1. Comment on the issue. A maintainer assigns it to you.
2. Read the task's `task-NN.md`. It is your specification, but the issue wins where the two differ.
3. Follow [Contributors: Resources](Contributors-Resources) from branch to pull request, and link the issue.

To add a language, read [Adding a Runtime](Contributors-Adding-a-Runtime) first.

### Out of scope

The roadmap leaves these out on purpose. You can propose them, but expect them to wait:

| Topic | Why |
|---|---|
| Billing, metering and quotas as a product | Separate commercial work |
| A marketplace to share functions across tenants | Needs the signing and provenance of E5 |
| A control plane active in several regions | Needs the contract of E1 and the SLO baseline of E7 |
| A graphical dashboard for non-agent users | The CLI and the API come first |

Work that fits no epic starts as an issue with the label `enhancement`. If it grows, maintainers move it to the roadmap.

## Next steps

- [Project Structure](Contributors-Project-Structure): find the code for your change.
- [Contributors: Resources](Contributors-Resources): tests, CI, commits and releases.
- [Roadmap](Reference-Roadmap): the themes behind the epics.
