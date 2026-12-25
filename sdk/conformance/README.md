# SDK conformance suite

The Sous SDKs in Go, TypeScript and Rust must behave alike: the same call gives
the same result, the same error and the same retries. This suite holds that in
scenarios that do not depend on a language. Each SDK has a runner: a small
interpreter of the format below and a table from each method of the format to
a call of the SDK. Every runner runs every scenario against the real local
stack (Tikti, CefasDB and codeQ, from `make stack-up`) and a Sous that runs on
it.

[`sdk/README.md`](../README.md) is the design of the SDKs. This file is the
specification of the suite, precise enough to write a runner from.

## Files

| Path | What it is |
|---|---|
| `scenarios/*.yaml` | The scenarios, one per file. This is what people edit. |
| `scenarios.json` | Every scenario in one JSON document, generated. The runners read this file, so they need no YAML parser. |
| `scenario.schema.json` | The JSON Schema of a scenario file. Its `$defs/suite` describes `scenarios.json`. |
| `fixtures/<name>/` | Function directories, each a `manifest.json` and the entry file it names. |
| `*.go` | The format as Go types, the methods of the suite, the rules of a scenario, and the interpreter that runs scenarios through a table of calls of an SDK. |
| `conformance_test.go` | The checks of the suite, which need no SDK and no stack. |
| `gosdk/` | The table of the Go runner: a call of package `client` for each method. |
| `cmd/conformance/` | The Go runner, which runs the suite with the Go SDK. |
| `run.sh` | What `make test-conformance` runs: the Sous under test and every runner against it. |

After a change to a scenario, write `scenarios.json` again:

```bash
go test ./sdk/conformance -run TestTheJSONIsTheYAML -update
```

`go test ./sdk/conformance` fails while `scenarios.json` and the YAML differ.

## Runners

### The Sous under test

The scenarios run against one Sous on the local stack. Its configuration is
the file that `hack/stack/stack.sh env` names as
`SOUS_STACK_CONFORMANCE_CONFIG`: the configuration of the stack tests, with
`cs_http_gateway.rate_limits.tenant_rps` at 20. The control plane applies that
rate to `:invoke`, and the gateway to its requests, for each tenant with a
bucket of its own. The scenario `error-rate-limited` crosses it in a few calls,
as a tenant that no other scenario uses. The other scenarios stay far below it.
It gives `SOUS_STACK_TENANT` the Cadence domain `sous-test`
(`cs_cadence_poller.tenant_domains`), which the worker bindings of the scenario
`workers` name.

`make test-conformance` starts that Sous on ports of its own, runs the runner
of each SDK against it, one after the other (Go, then TypeScript, then Rust),
and stops it when they end. A runner runs its scenarios one after the other:
some of them change what belongs to a whole tenant, such as its egress policy
and its signing keys, and must not run at the same time as another runner's.

### Environment

A runner reads these variables. It fails, and does not skip, when one it needs
is missing: a suite that did not run proves nothing.

| Variable | Meaning |
|---|---|
| `SOUS_CONFORMANCE_BASE_URL` | The control plane of the Sous under test: the client's `BaseURL`. |
| `SOUS_CONFORMANCE_GATEWAY_URL` | Its gateway: the client's `GatewayURL`. |
| `SOUS_CONFORMANCE_RUN` | Optional: a regular expression. Only the scenarios whose names it matches run. |
| `SOUS_CONFORMANCE_SUITE` | Optional: the absolute path of `scenarios.json`. Without it, `sdk/conformance/scenarios.json` of the repository. |
| `SOUS_CONFORMANCE_FIXTURES` | Optional: the absolute path of the directory of the fixtures. Without it, `sdk/conformance/fixtures` of the repository. |
| `SOUS_STACK_TENANT` | The tenant of the principals `default` and `reader`, and `${env.tenant}`. |
| `SOUS_STACK_LOGIN_CREDENTIAL` | The API key of `default`. |
| `SOUS_STACK_READER_CREDENTIAL` | The API key of `reader`. |
| `SOUS_STACK_OTHER_TENANT` | `${env.other_tenant}`: a tenant that no principal belongs to. |
| `SOUS_STACK_THROTTLED_TENANT` | The tenant of `throttled`, and `${env.throttled_tenant}`. |
| `SOUS_STACK_THROTTLED_CREDENTIAL` | The API key of `throttled`. |
| `SOUS_STACK_ADMIN_TENANT` | The tenant of `admin`, and `${env.admin_tenant}`. |
| `SOUS_STACK_ADMIN_CREDENTIAL` | The API key of `admin`. |

The `SOUS_STACK_*` variables come from `hack/stack/stack.sh env`; `make
test-conformance` sets the others but `SOUS_CONFORMANCE_RUN`, which it passes
on, and always sets the paths, since a runner of npm runs in `sdk/typescript`. `SOUS_CONFORMANCE_RUN` is a regular
expression in the common syntax of RE2, JavaScript and the Rust `regex` crate,
searched in the name, as `go test -run` does: `^error-` runs the error
scenarios.

### Principals and clients

A step acts as one of four principals. Each is a Tikti API key of a tenant,
which `make stack-up` creates:

| Principal | Tenant | Scopes |
|---|---|---|
| `default` | `SOUS_STACK_TENANT` | Every scope of the stack's dev tenant. |
| `reader` | `SOUS_STACK_TENANT` | `cs:function:read` alone. |
| `throttled` | `SOUS_STACK_THROTTLED_TENANT` | Every scope of the stack's dev tenant. No other scenario uses its tenant, whose `:invoke` rate `error-rate-limited` uses up. |
| `admin` | `SOUS_STACK_ADMIN_TENANT` | Every scope of the stack's dev tenant, and `cs:tenant:signing-key:rotate` and `cs:tenant:signing-key:revoke`. The scenarios that change what belongs to a whole tenant act as it, so the dev tenant and the stack tests never see the change. |

For each principal, the runner builds one client of its SDK:
- `BaseURL` and `GatewayURL` from the environment;
- `Tenant` the principal's, `Namespace` the SDK's default, `default`;
- the token source of an API key, with the token URL that `GET /v1/auth/provider`
  gives;
- the default retry policy.

The token source of an API key is what `auth.whoami` proves: the suite has no
other login.

A step with `tenant` calls with the copy of the client that `WithTenant` gives
(`withTenant`, `with_tenant`). A step with `namespace`, or in a scenario with
`namespace`, calls with the copy that `WithNamespace` gives.

### Output

A runner prints one line for each scenario it runs, in the order of
`scenarios.json`, on its standard output:

```
PASS deploy
FAIL error-not-found: step 1 (functions.get): want error 404 CS_NOT_FOUND, got result {"function":{...}}
```

`PASS <name>` when the scenario passed, `FAIL <name>: <reason>` when it did
not, with the reason on the same line. It may print more on its standard
error. It exits with a status other than 0 when a scenario failed, or when it
could not run: a missing variable, a `scenarios.json` of another format, or a
`SOUS_CONFORMANCE_RUN` that matches no scenario.

### Commands

Each runner is started from the root of the repository, with the
environment above:

| SDK | Command |
|---|---|
| Go | `go run ./sdk/conformance/cmd/conformance` |
| TypeScript | `npm --prefix sdk/typescript ci`, then `npm --prefix sdk/typescript run conformance` |
| Rust | `cargo run --locked --manifest-path sdk/rust/Cargo.toml --example conformance` |

`make test-conformance` runs them all, with `run.sh`, on the stack that `make
stack-up` started. `SOUS_CONFORMANCE_RUNNERS` chooses the runners (`go
typescript rust` when unset), and `CARGO` the cargo of the Rust runner:

```bash
make test-conformance
SOUS_CONFORMANCE_RUNNERS=go SOUS_CONFORMANCE_RUN='^error-' make test-conformance
make test-conformance CARGO="cargo +1.94.0"
```


## A scenario file

```yaml
# yaml-language-server: $schema=../scenario.schema.json
name: invoke-sync
description: >-
  A synchronous invocation answers with what the function returned...
vars:
  fn: "conf-${run}-sync"
steps:
  - name: invoke it through its alias and wait for the answer
    call: invocations.sync
    args:
      function: "${fn}"
      body: {ref: {alias: live}, event: {name: conformance}}
    expect:
      result: {status: success, result: {statusCode: 200}}
    save: {act: activation_id}
cleanup:
  - call: functions.delete
    args: {function: "${fn}"}
```

| Member | Required | Meaning |
|---|---|---|
| `name` | yes | The name of the file without `.yaml`: lower-case words joined by `-`. |
| `description` | yes | What the scenario proves. |
| `namespace` | no | A template: the namespace of every step that names none. |
| `vars` | no | Variables computed once, before the first step. Each value is a template that may refer to `${run}` and `${env.*}` only. |
| `steps` | yes | The steps, at least one, run in order. The first that fails ends them. |
| `cleanup` | no | Steps that run after the others, whatever happened (see [Cleanup](#cleanup)). |

`scenarios.json` is `{"format": "sous-conformance/v1", "scenarios": [...]}`,
with the scenarios in the order of their names. A runner refuses another
`format`.

## A step

| Member | Required | Meaning |
|---|---|---|
| `name` | no | What the step does, for reports. |
| `call` | yes | The method, from the [table of methods](#methods). |
| `as` | no | The principal: `default`, `reader`, `throttled` or `admin`. `default` when absent. |
| `tenant` | no | A template: call for this tenant instead of the principal's. |
| `namespace` | no | A template: call in this namespace. It wins over the scenario's. |
| `args` | no | The arguments of the method, by name. |
| `timeout_ms` | no | How long one attempt may take, after which the runner cancels it. 60000 when absent. |
| `eventually` | no | `{timeout_ms, interval_ms}`: try again while the outcome does not meet the expectation (see [Eventually](#eventually)). |
| `expect` | no | What the call must give (see [Expectations](#expectations)). Success, with no further check, when absent. |
| `save` | no | `{variable: path}`: values of the result for later steps (see [Saving](#saving)). |

## Methods

A method is named `service.method`, the service and the method of
[`sdk/README.md`](../README.md#services-and-methods) in lower camel case:
`Functions.ListPage` is `functions.listPage`, `Versions.SBOM` is
`versions.sbom`. The table lists every method of the SDKs, and the scenarios
call each one. A runner maps each to a call of its SDK.

An argument whose name ends in `?` is optional. A query of `*` takes
parameters of any name. The result is what the call returns, as the JSON of
the wire: the members and values that the API sends, with their names on the
wire (`snake_case`, as package `api` and the OpenAPI document name them). A
runner turns what its SDK returns into that JSON. A result of `none` is
`null`.

| Method | Arguments | Query | Result |
|---|---|---|---|
| `health.live` | | | `api.Status` |
| `health.ready` | | | `api.Status` |
| `info.get` | | | `api.Info` |
| `auth.provider` | | | `api.LoginInfo` |
| `auth.whoami` | | | `api.Whoami` |
| `namespaces.list` | `query?` | `limit` | array of `api.Namespace` |
| `namespaces.listPage` | `query?` | `limit`, `cursor` | `api.List[api.Namespace]` |
| `functions.create` | `body`, `idempotency_key?` | | `api.Function` |
| `functions.list` | `query?` | `limit` | array of `api.Function` |
| `functions.listPage` | `query?` | `limit`, `cursor` | `api.List[api.Function]` |
| `functions.get` | `function` | | `api.FunctionDetail` |
| `functions.delete` | `function` | | none |
| `functions.uploadDraft` | `function`, `body`, `idempotency_key?` | | `api.DraftUploaded` |
| `functions.deploy` | `fixture`, `function?`, `alias?`, `config?` | | `api.VersionPublished` |
| `versions.publish` | `function`, `body`, `idempotency_key?` | | `api.VersionPublished` |
| `versions.list` | `function`, `query?` | `limit` | array of `api.Version` |
| `versions.listPage` | `function`, `query?` | `limit`, `cursor` | `api.List[api.Version]` |
| `versions.get` | `function`, `version` | | `api.Version` |
| `versions.sbom` | `function`, `version` | | the CycloneDX document |
| `aliases.set` | `function`, `alias`, `body`, `idempotency_key?` | | `api.Alias` |
| `aliases.get` | `function`, `alias` | | `api.Alias` |
| `aliases.list` | `function`, `query?` | `limit` | array of `api.Alias` |
| `aliases.listPage` | `function`, `query?` | `limit`, `cursor` | `api.List[api.Alias]` |
| `aliases.delete` | `function`, `alias` | | none |
| `invocations.sync` | `function`, `body`, `idempotency_key?` | | `api.InvokeResult` |
| `invocations.async` | `function`, `body`, `idempotency_key?` | | `api.InvokeQueued` |
| `invocations.wait` | `activation_id` | | `api.Activation` |
| `invocations.http` | `function`, `ref`, `method`, `subpath?`, `query?`, `headers?`, `body?`, `idempotency_key?` | `*` | `{status, headers, body}` |
| `activations.list` | `query?` | `namespace`, `function`, `status`, `since`, `until`, `limit` | array of `api.Activation` |
| `activations.listPage` | `query?` | `namespace`, `function`, `status`, `since`, `until`, `limit`, `cursor` | `api.List[api.Activation]` |
| `activations.get` | `activation_id` | | `api.Activation` |
| `activations.tree` | `activation_id` | | `api.ActivationTree` |
| `logs.list` | `activation_id`, `query?` | `limit` | array of strings |
| `logs.listPage` | `activation_id`, `query?` | `limit`, `cursor` | `api.ActivationLogs` |
| `logs.follow` | `activation_id` | | array of `api.LogEntry` |
| `schedules.create` | `body`, `idempotency_key?` | | `api.Schedule` |
| `schedules.list` | `query?` | `limit` | array of `api.Schedule` |
| `schedules.listPage` | `query?` | `limit`, `cursor` | `api.List[api.Schedule]` |
| `schedules.get` | `name` | | `api.Schedule` |
| `schedules.update` | `name`, `body`, `idempotency_key?` | | `api.Schedule` |
| `schedules.delete` | `name` | | none |
| `workers.create` | `body`, `idempotency_key?` | | `api.WorkerBinding` |
| `workers.list` | `query?` | `limit` | array of `api.WorkerBinding` |
| `workers.listPage` | `query?` | `limit`, `cursor` | `api.List[api.WorkerBinding]` |
| `workers.get` | `name` | | `api.WorkerBinding` |
| `workers.update` | `name`, `body`, `idempotency_key?` | | `api.WorkerBinding` |
| `workers.delete` | `name` | | none |
| `subscriptions.create` | `body`, `idempotency_key?` | | `api.Subscription` |
| `subscriptions.list` | `query?` | `limit` | array of `api.Subscription` |
| `subscriptions.listPage` | `query?` | `limit`, `cursor` | `api.List[api.Subscription]` |
| `subscriptions.get` | `name` | | `api.Subscription` |
| `subscriptions.update` | `name`, `body`, `idempotency_key?` | | `api.Subscription` |
| `subscriptions.delete` | `name` | | none |
| `subscriptions.enable` | `name`, `idempotency_key?` | | `api.Subscription` |
| `subscriptions.disable` | `name`, `idempotency_key?` | | `api.Subscription` |
| `egress.get` | | | `api.AppliedEgressPolicy` |
| `egress.put` | `body`, `idempotency_key?` | | `api.AppliedEgressPolicy` |
| `audit.list` | `query?` | `since`, `actor`, `action`, `limit` | array of `api.AuditEvent` |
| `audit.listPage` | `query?` | `since`, `actor`, `action`, `limit`, `cursor` | `api.List[api.AuditEvent]` |
| `signingKeys.rotate` | | | `api.RotatedSigningKey` |
| `signingKeys.active` | | | `api.SigningKey` |
| `signingKeys.revoke` | `kid`, `idempotency_key?` | | `api.SigningKey` |

The arguments:

| Argument | Value | Meaning |
|---|---|---|
| `function` | string | The name of the function: `{name}` in the path, `{function}` in the gateway's. |
| `alias` | string | The alias: `{alias}` in the path. |
| `version` | integer | The version: `{version}` in the path. |
| `name` | string | The name of the schedule, worker binding or subscription: `{name}` in the path. |
| `kid` | string | The signing key: `{kid}` in the path. |
| `activation_id` | string | The activation: `{activation_id}` in the path. |
| `body` | object | The body of the request, as its JSON on the wire: the request type of the operation in package `api`, such as `api.CreateFunctionRequest` or `api.EgressPolicy`. A runner gives it to its SDK in whatever form the method takes. `invocations.http` takes a string instead: the bytes of the body, as UTF-8. |
| `query` | object | Query parameters by their names on the wire, strings or numbers. For a method that returns every item (`functions.list`, `logs.list`...), `limit` is the size of the pages the SDK reads. `since` and `until` are UNIX milliseconds. |
| `idempotency_key` | string | The call option that sends `Idempotency-Key`: `client.IdempotencyKey(k)`, `{ idempotencyKey }`, `.idempotency_key(k)`. |
| `fixture` | string | `functions.deploy`: the directory `fixtures/<fixture>` of the suite. |
| `config` | object | `functions.deploy`: the `config` of the publish, as `api.VersionConfig` on the wire. |
| `ref` | string | `invocations.http`: the alias or the version that `{ref}` names in the gateway's path. |
| `method` | string | `invocations.http`: the HTTP method, such as `GET` or `POST`. |
| `subpath` | string | `invocations.http`: what follows `{ref}` in the path, without its leading `/`. |
| `headers` | object | `invocations.http`: request headers, each a string by its name. |

An object argument may also be one `${variable}` that holds an object, such as
a result a step saved whole.

What some methods do besides their operation:
- `invocations.sync` and `invocations.async` set the mode themselves: their
  `body` is an `api.InvokeAPIRequest` without `mode`.
- `invocations.wait` reads the activation with `?wait=` until it has ended,
  and returns it.
- `invocations.http` sends the request to the gateway, at
  `{GatewayURL}/v1/web/{tenant}/{namespace}/{function}/{ref}`, followed by
  `/{subpath}` when there is one. Its
  result is `{"status": n, "headers": {...}, "body": "..."}`: the HTTP status;
  the headers of the answer by their names in lower case, the values of a
  header that comes more than once joined by `, `; and the body as UTF-8 text.
  An answer outside 2xx is a result too, also in the error envelope when the
  gateway marked it `X-CS-Answer-From: function`, unless it is the gateway's
  own error, which is an API error.
- `logs.list` returns the lines of the log in order, as strings, from every
  page. The SDKs yield `LogEntry` items; a runner gives each one's `line`.
- `logs.listPage` returns the page as the operation answers it,
  `api.ActivationLogs`: `{chunks, cursor, next_cursor, truncated}`.
- `logs.follow` returns the entries it read, in order, once the SDK's follow
  has ended: when the activation has ended and its log has been read to the
  end.
- `functions.deploy` deploys the fixture as the function `function` of the
  client's namespace, as [`sdk/README.md`](../README.md#deploy) says: it
  creates the function when it is missing, uploads the draft, publishes it
  with `config`, and points `alias` at the new version. It returns what the
  publish answered, `api.VersionPublished`. Without `function`, the runner
  gives the SDK's deploy no name, and the SDK names the function: by the
  `name` of the fixture's manifest, or else by the name of its directory.
- `versions.sbom` returns the SBOM of the version, the JSON document the
  operation answers.
- A method that returns every item reads page after page until a page has no
  `next_cursor`, and returns the items of all of them.

## Values

### Variables and templates

A template is a string in which `${name}` stands for the value of a variable.
Every string of `args`, `expect`, `tenant`, `namespace` and `vars` is a
template. The variables are:

| Variable | Value |
|---|---|
| `run` | 8 characters from `a-z0-9`, random, new for each run of a scenario. Names built from it are the scenario's own, whatever else runs: `conf-${run}-sync`. |
| `env.tenant`, `env.other_tenant`, `env.throttled_tenant`, `env.admin_tenant` | From the environment, as above. |
| A name of `vars` | Its value, computed before the first step. |
| A name of a `save` | The value saved by an earlier step. |

Names of `vars` and `save` match `^[a-z][a-z0-9_]*$` and are not `run`.

A template that is one `${name}` and nothing else takes the value of the
variable with its JSON type: `"${max_bundle}"` is the number saved, not a
string. In any other template, each `${name}` is replaced by the text of the
value: a string as it is, a number in decimal without a fraction when it is
whole, a boolean as `true` or `false`. A value that is an object, an array or
`null` cannot be part of a longer template. A `${` always starts a reference:
the format has no escape.

### Generators

In `args`, an object with one member whose name starts with `$` is a
generator. The runner replaces it with the value it makes:

| Generator | Makes |
|---|---|
| `{"$base64_fill": {"bytes": n, "plus": m}}` | A string: the standard base64 (RFC 4648, with padding) of `n + m` bytes, each the letter `a`. `n` is an integer or one `${variable}`; `m` is an integer, 0 when absent. |
| `{"$fixture_files": "<fixture>"}` | An object: `manifest.json` of the fixture, and the file its `entry` names, each in standard base64 by its name. It is the `files` of an `api.UploadDraftRequest`. |

## Expectations

A step's call has one of three outcomes:
- **a result**: the method returned, and the runner has turned what it returned
  into the JSON of the wire;
- **an API error**: the SDK's typed error of an answer outside 2xx (Go
  `*client.APIError`, TypeScript `SousApiError`, Rust `Error::Api`), with its
  HTTP status, its `CS_*` code and its `Retry-After`;
- **a failure**: anything else, such as a network error, an attempt that took
  longer than `timeout_ms`, or an answer the SDK could not read.

`expect` holds either `error`, or `result` and `list`, or nothing:

| `expect` | The step passes when |
|---|---|
| absent | the outcome is a result. |
| `result` and `list` | the outcome is a result that matches `result` and meets `list`. |
| `error` | the outcome is an API error with its members. |

A failure never passes.

### Matching a result

The result matches `result` as a subset:
- an object matches when the result is an object and each member of the
  expected object matches the member of the same name, members the
  expectation does not name being free;
- an array matches an array of the same length, item by item;
- a string, a boolean or `null` matches an equal value, and a number a number
  of the same value (`1` and `1.0` are equal);
- an object whose members all start with `$` is a matcher, below.

A member the result does not have matches `null`, `""`, `0`, `false`, `[]` and
`{}`, and nothing else: an SDK, like package `api`, may leave out a member that
is empty.

A matcher has one or more of these members, and matches when all of them do:

| Matcher | Matches |
|---|---|
| `{"$type": t}` | A value of type `t`: `string`, `number`, `integer` (a number without a fraction), `boolean`, `object`, `array` or `null`. A missing member is `null`. |
| `{"$contains": x}` | A string that holds the string `x`, or an array that has an item that matches `x`. |
| `{"$not": x}` | A value that does not match `x`. |
| `{"$len": n}` | An array of `n` items. |
| `{"$gte": n}`, `{"$lte": n}` | A number at least, or at most, `n`. |

`$contains`, `$len`, `$gte` and `$lte` do not match a missing member.

### Errors

`error` is `{status, code, retry_after}`:
- `status`, required: the HTTP status of the answer;
- `code`: the `CS_*` code of its envelope;
- `retry_after`: `present` when the SDK's error must carry a `Retry-After`
  (in Go, a `RetryAfter` above 0), `absent` when it must not.

Retries are the SDK's own and happen inside the call: an error expectation
sees the error the SDK returned after them. `error-rate-limited` relies on
this: a `POST` without `Idempotency-Key` is not retried, so the 429 reaches it.

### Lists

`list` checks the items of a result: the result itself when it is an array,
its `items` when it is a page (`api.List[T]`).

| Member | The list passes when it |
|---|---|
| `count` | has that many items. |
| `min_count` | has at least that many items. |
| `contains` | has, for each value, an item that matches it. |
| `excludes` | has, for each value, no item that matches it. |

### Saving

`save` maps a variable to a path into the result: names of members and
indexes of arrays, separated by dots, such as `activation_id`,
`limits.max_bundle_bytes` or `items.0.name`; or `.`, the whole result. A step
saves once it has passed. A path that leads nowhere fails the step.

### Eventually

What the system does a moment after a call, such as storing the log of queued
work, is checked with `eventually: {timeout_ms, interval_ms}`. The runner
makes the call again, `interval_ms` after the end of the attempt before, while
the outcome does not meet the expectation and less than `timeout_ms` has passed
since the first attempt started. The step passes at the first attempt whose
outcome meets it, and otherwise fails with the outcome of the last. The
templates and generators of the step are evaluated once, before the first
attempt.

### Cleanup

The runner runs every step of `cleanup` after the steps, whether they passed or
not. A cleanup step has no `expect`, `save` or `eventually`; it passes on a
result and on an API error with status 404, since what it deletes may be gone
already. A cleanup step that refers to a variable that no step saved is
skipped. When the steps passed, a cleanup step that fails fails the scenario;
when they did not, the runner only reports it.

## Running a scenario

```
run := 8 random characters from a-z0-9
vars := {run, env.*} + each var of the scenario, evaluated
for each step:
    client := the principal's (as), WithTenant(tenant), WithNamespace(namespace or the scenario's)
    args := the step's args, with templates evaluated and generators made
    expect := the step's expect, with templates evaluated
    first := now
    loop:
        outcome := call the method with args, cancelled after timeout_ms
        if outcome meets expect: break
        if eventually is unset or now - first >= eventually.timeout_ms: fail the step
        wait eventually.interval_ms
    save each path of the result into vars
run the cleanup
```

A runner reports each scenario as passed or failed. A failure names the
scenario, the step (its number, `name` and `call`), what the step expected and
the outcome: the result as JSON, or the error's status, code and `Retry-After`.

## Fixtures

Each directory of `fixtures/` is a function as a developer keeps it: its
`manifest.json` and the entry file the manifest names. They are cs-js
functions:

| Fixture | Does |
|---|---|
| `hello` | Answers `{"message":"hello, <event.name>"}` and logs `greeting <event.name>`. |
| `logger` | Logs `line 1 of 3`, `line 2 of 3` and `line 3 of 3`, and answers `logged 3 lines`. |
| `live-logger` | Its log is live. Logs `before the gate`, waits until the gate `event.gate` is open, logs `after the gate` and answers `done`. With `event.open` it opens the gate and answers `opened`. |
| `answer-v1`, `answer-v2` | Answer `v1` and `v2`: two versions of one function for an alias to move between. |
| `echo` | Answers a request through the gateway with its method, path, query and `x-greeting` header in the headers `x-echo-*`, and its body as the body: 201 for a `POST`, 404 for a path that ends in `/missing`, 200 otherwise. |
| `named` | Answers `named-by-manifest`, the name its manifest gives the function, which is not the name of its directory. |

A fixture is the directory that `functions.deploy` reads, and the files of
`$fixture_files`. The scenarios name it under its own name; the function it
becomes is named by the step, or by the SDK when the step names none. Only
the manifest of `named` has a `name`.

## The checks of the suite

`go test ./sdk/conformance` needs no SDK and no stack. It fails when:
- a scenario does not follow the format: an unknown member, method, argument,
  principal, matcher or generator, a variable used before it is set, an
  expectation the method cannot meet;
- `scenarios.json` is not the YAML;
- a method of the suite is not a method of `sdk/README.md`, or this file lists
  the methods otherwise than the Go table does;
- `scenario.schema.json` does not have the members of the Go types;
- a fixture is not a function that the server would publish, or no scenario
  uses it;
- an expected error has another status than the one
  [Reference: Error Codes](../../wiki/Reference-Error-Codes.md) gives its code;
- the table of [Clients](../../wiki/Developers-Clients.md#compatibility-with-api-v1)
  that says which scenarios hold the SDKs to which operations misses one, or
  names one that is not;
- an operation of the OpenAPI document that the SDKs have is reached by no
  scenario, or a method of the suite is called by none. A step of
  `invocations.http` reaches the operation of its method, with or without
  `Path` as it has a `subpath` or not.

`go test -v -run TestCoverage ./sdk/conformance` reports which steps reach
which operation.
