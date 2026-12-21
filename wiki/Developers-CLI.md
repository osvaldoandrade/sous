# Developers: CLI

The `cs` command-line tool is the primary developer-facing entry point for SOUS. It is a single static Go binary built from [`cmd/cs-cli`](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli) and shipped without external runtime dependencies; only `cs fn test` of a `cs-python` function needs a `python3` on the `PATH`. Every operation the CLI performs against a running cluster is a direct call to the SOUS control plane over HTTPS; the CLI is a convenience wrapper around the same JSON endpoints documented in [REST API](Developers-REST-API). An operator who prefers `curl` or a generated SDK can substitute either at any time without loss of functionality.

The mental model is intentionally narrow. A single `cs` binary keeps one session per user in a JSON file, `auth.json`, under the user's configuration directory (`$XDG_CONFIG_HOME/code-sous/` or `$HOME/.config/code-sous/` on Linux; [Config file location](#config-file-location) lists the other platforms). `cs auth login` creates the session: it exchanges a [Tikti](Enabled-Services-Tikti-IAM) API key of the tenant for an access token, asks the control plane whether it accepts that token, and stores the control-plane URL, the tenant, the token and the key. Every other command reads the session and sends the token as a bearer token. A token of an API key lasts ten minutes, and the CLI replaces it before it expires, so the developer logs in once per key. There are no profiles and no per-command credential overrides. This keeps the CLI's surface small enough to be auditable in a single sitting and predictable enough to script against.

One feature deserves a callout up front because it is the keystone of the SOUS developer experience: `cs fn test` runs the function bundle through the same runtime code that the cluster's invoker (the `invoker` role of `cs-server`, see [Architecture](Operators-Architecture)) uses to serve production traffic, for each of the three runtimes: `cs-js` (goja), `cs-python` (the host's CPython) and `cs-wasm` (wazero). There is no mock of the runtime. `manifest.json` and the entry file of the runtime the manifest names (`function.js`, `function.py` or `module.wasm`) are canonicalised into a bundle ([`internal/bundle`](https://github.com/osvaldoandrade/sous/blob/main/internal/bundle)) and handed to the runner of that runtime ([`internal/runtime`](https://github.com/osvaldoandrade/sous/blob/main/internal/runtime)). The runner's `cs.kv` lasts as long as the command, and `cs.codeq.publish` sends nothing. The time limit is the manifest's `limits.timeoutMs`, or three seconds without one. The memory limit is not applied locally: in the cluster the function's own process keeps it, and `cs fn test` starts no such process. The activation envelope (`activation_id`, `tenant`, `namespace`, `principal`, `trigger`, `deadline_ms`) is fabricated locally with the trigger type pinned to `api`. A function that passes `cs fn test` against a representative event therefore runs the same code path in production; what differs is the store behind `cs.kv`, the queue behind `cs.codeq`, the identity, and the memory limit.

Two ergonomic conventions cut across every subcommand and are worth internalising up front. First, flag parsing is permissive about argument ordering: positional arguments may appear before or after their accompanying flags, so `cs fn init reconcile --template scheduled-job` and `cs fn init --template scheduled-job reconcile` are equivalent. The reordering happens in `reorderFlags` in [`cmd/cs-cli/main.go`](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli/main.go) and applies to every subcommand. Second, function references are spelled as `function@alias-or-version` throughout — `reconcile@prod` selects whatever version the `prod` alias currently resolves to; `reconcile@17` pins version 17. The numeric/string disambiguation happens by attempting `strconv.ParseInt` first; if it fails, the suffix is interpreted as an alias name. The `cs fn invoke`, `cs schedule create --fn`, and `cs cadence worker create --activity` commands all follow this convention, so the spelling is portable.

The remainder of this page is the exhaustive reference. Commands are documented group by group, in the order `cs help` lists the groups: `auth`, `fn`, `http`, `schedule`, `cadence`, `doctor`, `version` and `help`; within `fn`, `cs fn test` comes right after `cs fn init`, the order in which a developer uses them. Each section opens with the usage line that `cs help <command>` prints, then prose that explains intent and behaviour, the flags, an example, and the relevant exit-code semantics. `cs help` is the source of truth: when this page and `cs help` disagree, `cs help` is right.

## Top-level synopsis

```
cs <command> [arguments] [flags]
```

The commands are:

| Command | Summary |
| --- | --- |
| `cs auth login` | Log in with a Tikti API key of the tenant and keep the session alive. |
| `cs auth whoami` | Show who the session is, for which tenant and with which roles. |
| `cs auth token` | Print an access token that is still valid, for other tools. |
| `cs auth logout` | Remove the saved session. |
| `cs fn init` | Write a new function from a template. |
| `cs fn create` | Create a function. |
| `cs fn test` | Run a function from a directory on this machine, without the platform. |
| `cs fn draft upload` | Upload a function's code as a draft. |
| `cs fn publish` | Publish a draft as the next version of the function. |
| `cs fn alias set` | Point an alias at a version. |
| `cs fn invoke` | Invoke a function and print its result. |
| `cs fn logs` | Print the logs of an activation, or follow them with `--follow`. |
| `cs http invoke` | Send a request to a path of the API with the session's token. |
| `cs schedule create` | Invoke a function at a fixed interval. |
| `cs schedule delete` | Delete a schedule. |
| `cs cadence worker create` | Run a function as a Cadence activity. |
| `cs doctor` | Check the session, the control plane and the local runtime. |
| `cs version` | Print the version of cs. |
| `cs help` | Show the commands, or the usage and flags of one. |

The table of commands is fixed at compile time in [`cmd/cs-cli/commands.go`](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli/commands.go); the CLI does not load plugins or look up command names dynamically. The dispatcher, `cs help` and the test that checks the commands this wiki shows all read that one table.

### Help and version

- `cs help` prints the overview above. `cs help <command>` (for example `cs help fn publish`) and `cs <command> --help` print the usage line, the summary and every flag of one command, with its default. `cs help <group>` and `cs <group> --help` (for example `cs fn --help`) list the commands of a group.
- `cs help -o json` prints every command with its usage line, summary and flags as one JSON array; `cs help <command> -o json` prints one command. Scripts and agents can read the CLI's surface from it instead of this page.
- `cs version` and `cs --version` print the version of the binary, its commit, the build date and the Go version. `cs-server --version` prints the same for the server.

Without any arguments `cs` prints the overview, then `error: a command is required` and `run: cs help` on standard error, and exits `1`. An unknown command (`error: unknown command: <name>`) or a group without a command (`error: fn subcommand required`) also exits `1`.

### Output

Every command takes `-o json`, or `--output json`; the default is `-o text`. Commands that answer with an object of the control plane (`fn create`, `fn draft upload`, `fn publish`, `fn alias set`, `fn invoke`, `schedule create`, `schedule delete`, `cadence worker create`) print that JSON as the control plane sent it, in both modes. `cs fn test` prints the outcome of the run as JSON in both modes. The other commands print text by default and an object with the same facts under `-o json`; each section below names its fields.

Errors go to standard error, never to standard output, so `-o json` output can be piped to `jq` as it is. The first line starts with `error:`, and further lines give the `cause:` and the `next step:` (see [Exit codes](#exit-codes)). The exit code says what kind of failure it was: `1` for usage or configuration, `2` for the server, `3` for a function that ran and failed.

### Names in request paths

The commands put the tenant of the session and the names they are given (namespace, function, alias, schedule) into the path of the request, each escaped as one path segment. A name therefore cannot reach another route: `cs fn alias set reconcile 'prod?x' --version 1` addresses the alias `prod?x`, which the control plane refuses as an invalid name, and not the alias `prod`. A name that is empty, `.` or `..` is refused with exit code `1` before anything is sent.

A typical local-development session walks through the lifecycle from blank directory to live invocation:

```mermaid
flowchart LR
  A[cs auth login] --> B[cs fn init reconcile]
  B --> C[cs fn test --path reconcile]
  C --> D[cs fn create reconcile]
  D --> E[cs fn draft upload reconcile]
  E --> F[cs fn publish reconcile --draft drf_... --alias prod]
  F --> G[cs fn invoke reconcile@prod]
  G --> H[cs fn logs --activation <id>]
```

The same flow can be driven end-to-end via the [REST API](Developers-REST-API); the CLI's only value-add is convenience, argv-friendly flag parsing, and the offline runtime parity provided by `cs fn test`.

## cs auth

The `auth` group manages the session that every other command uses. It has four subcommands: `login` creates the session, `whoami` asks the control plane how it reads the session's token, `token` prints a valid access token for other tools, and `logout` deletes the session. Accounts, keys and token issuance belong to [Tikti](Enabled-Services-Tikti-IAM); the CLI holds one Tikti API key and exchanges it for access tokens.

Without a session, every command that needs one fails the same way:

```
$ cs fn create reconcile
error: not logged in
cause: open /home/me/.config/code-sous/auth.json: no such file or directory
next step: run `cs auth login`
```

### cs auth login

```
cs auth login [--credential-file <file>] [flags]
```

`cs auth login` logs in with a Tikti API key of the tenant, issued for the audience this Sous installation accepts (the tenant's `sous` client in Tikti). A tenant administrator creates the key in Tikti, as described in [Tikti IAM](Enabled-Services-Tikti-IAM#api-keys-for-the-cli), and hands it to the developer together with the control-plane URL.

The key is never a flag value. The CLI reads it from the file named by `--credential-file`; without that flag, from the `CS_CREDENTIAL` environment variable; without either, from standard input. When standard input is a terminal the CLI prompts for the key and does not echo it; piped input is read as it is. Whitespace around the key is dropped.

The login then takes four steps, and stores the session only when all of them succeed:

1. It asks the control plane where Tikti is, with `GET /v1/auth/provider`, which needs no token. `--tikti-url` replaces this step.
2. It exchanges the key for an access token at Tikti's `/v1/oauth2/token` (OAuth 2.0 `client_credentials`; the key is sent as `client_secret`).
3. It asks the control plane how it reads that token, with `GET /v1/auth/whoami`.
4. It stores the session.

The tenant comes from the token. `--tenant` is optional and only checks it: when the token is for another tenant, the login fails and nothing is stored. A login that fails at any step leaves an existing session as it was.

| Flag | Default | Description |
| --- | --- | --- |
| `--api-url <url>` | `http://localhost:8080` | Control-plane base URL, with the scheme `http` or `https`. Trailing slashes are dropped. |
| `--credential-file <file>` | (none) | File that holds the API key. Without it the key is read from `CS_CREDENTIAL`, or from standard input. |
| `--tikti-url <url>` | (the Tikti the control plane names) | Base URL of Tikti. The key is exchanged at `<url>/v1/oauth2/token` and the control plane is not asked where Tikti is. |
| `--tenant <tenant>` | (the tenant of the key) | Tenant the login must be for. A key of another tenant is an error. |
| `--token <token>` | `$CS_TOKEN` | Log in with an access token issued elsewhere, instead of an API key. See below. |

Example, with the key that `make stack-up` writes for the local stack:

```
$ cs auth login --api-url http://localhost:8080 --credential-file .stack/run/sous-acme-dev.credential
logged in to http://localhost:8080 as apikey:ak_x7k2mqp4wnd5rtv3hjlc (tenant acme-dev)
saved the session to /home/me/.config/code-sous/auth.json
```

The subject of an API key is `apikey:<key id>`. The second line names the session file, which [File schema](#file-schema) describes. Neither the key nor the token is printed. With `-o json` the command prints one object instead, with the fields `api_url`, `subject`, `tenant`, `renews` (`true` for a session with an API key), `token_expires_at` (Unix seconds) and `session_file`.

Example, typing the key at the prompt, which names the host the key is sent to:

```
$ cs auth login --api-url https://sous.example.com
Tikti API key for tikti.example.com:
logged in to https://sous.example.com as apikey:ak_x7k2mqp4wnd5rtv3hjlc (tenant acme-dev)
saved the session to /home/me/.config/code-sous/auth.json
```

Tikti issues the tokens of an API key for ten minutes by default. Before each command the CLI looks at the stored token; when it has less than 60 seconds left, the CLI exchanges the key for a new token and stores it. `cs fn logs --follow` does the same while it runs. The developer therefore logs in once per key. When the key is revoked in Tikti, or expires there, the next renewal is refused, so the session ends within ten minutes.

The requests that carry the key do not follow redirects, so the key goes only to the address that the control plane or `--tikti-url` named. When the key would travel over plain `http://` to a host that is not loopback, the CLI prints `warning: the API key goes to <host> without TLS` on standard error and continues. It also warns when it was the control plane that named Tikti and the control plane was asked over plain `http://` on a host that is not loopback, because whoever can alter that answer chooses where the key is sent; `--tikti-url` removes the question.

`--token`, or the `CS_TOKEN` environment variable, logs in with an access token that was issued elsewhere. On the local stack, `make -s stack-token` prints one for the development user. The CLI checks the token with `GET /v1/auth/whoami` as it does for a key, and prints when it expires:

```
$ cs auth login --token "$(make -s stack-token)"
logged in to http://localhost:8080 as 0b6f6d0e-52c1-4f5c-9a55-2c1d3f6c7a10 (tenant acme-dev)
the token expires at 2026-12-18T02:10:19Z; log in again after that
saved the session to /home/me/.config/code-sous/auth.json
```

Such a session cannot be renewed. It ends when the token expires, and commands then fail with `the access token expired at <time>` and the next step. `--token` together with `--credential-file` is refused. `CS_TOKEN` is used only when there is no `--credential-file` and `CS_CREDENTIAL` is not set: when both variables are set, the key wins.

A failed login says what went wrong on the first line and what to do on the `next step:` line:

| First line | Meaning | Exit code |
| --- | --- | --- |
| `could not reach the control plane at <api_url>` | The control plane does not answer at `--api-url`. | `2` |
| `no API key given` | There is no `--credential-file`, `CS_CREDENTIAL` is not set, and standard input is empty. | `1` |
| `Tikti refused the API key` | The key is mistyped, expired or revoked, or belongs to another Tikti. | `1` |
| `could not get an access token from Tikti at <token_url>` | Tikti cannot be reached, or did not answer the exchange. | `2` |
| `Sous at <api_url> refused the token: <code> <message>` | Tikti issued a token, but this Sous does not accept it: the key is for another audience, or of another Tikti, than the one this installation is configured with. | `1` |
| `the login is for tenant "<a>", not "<b>"` | `--tenant` names a tenant other than the key's. | `1` |

Exit codes: `0` on success; `1` when the usage is wrong, no key is given, or the key or the token is refused; `2` when the control plane or Tikti cannot be reached.

### cs auth whoami

```
cs auth whoami [flags]
```

`cs auth whoami` asks the control plane how it reads the session's token (`GET /v1/auth/whoami`) and prints five lines: the subject, the tenant, the control-plane URL, how the session was created, and the roles. The roles are the actions the token grants, which are the scopes of the key in Tikti; they are printed on one line, separated by spaces. Because the answer comes from the control plane, a `whoami` that succeeds shows that the session works against the running installation. Neither the key nor the token is printed.

The command takes no flags but `-o json`, which prints the same five facts as an object with the fields `subject`, `tenant`, `api_url`, `login` and `roles` (an array).

Example (the `roles:` line is shortened here):

```
$ cs auth whoami
subject: apikey:ak_x7k2mqp4wnd5rtv3hjlc
tenant:  acme-dev
api_url: http://localhost:8080
login:   API key, the token is renewed when it expires
roles:   cs:activation:read cs:audit:read cs:cadence:worker:create ... cs:tenant:signing-key:read
```

For a session created with `--token`, the `login:` line reads `access token, expires at 2026-12-18T02:10:19Z`.

Exit codes: `0` on success; `1` when there is no session, the session file is not valid, the access token of a `--token` session has expired, Tikti refuses the key at a renewal, or Sous refuses the token; `2` when the control plane or Tikti cannot be reached.

### cs auth token

```
cs auth token [flags]
```

`cs auth token` prints an access token that is valid now, and nothing else, so that other tools can use the session. Like every other command it first replaces a token that is about to expire, when the session has an API key. The token grants what the session grants until it expires; treat it as a secret.

The command takes no flags but `-o json`, which prints `{"token": "...", "expires_at": <Unix seconds>}`.

Example:

```
$ cs auth token
eyJhbGciOiJSUzI1NiIsImtpZCI6...

$ curl -H "Authorization: Bearer $(cs auth token)" \
    http://localhost:8080/v1/tenants/acme-dev/namespaces/default/functions/reconcile
```

Exit codes: `0` on success; `1` when there is no session, the session file is not valid, the access token of a `--token` session has expired, or Tikti refuses the key at a renewal; `2` when Tikti cannot be reached for a renewal.

### cs auth logout

```
cs auth logout [flags]
```

`cs auth logout` deletes the session file, and with it the stored key and token. It contacts neither Tikti nor the control plane: the key stays valid in Tikti until it expires or an administrator revokes it there. Without a session the command does nothing and still succeeds.

The command takes no flags but `-o json`, which prints `{"removed": "<path of the session file>"}`.

Example:

```
$ cs auth logout
logged out: removed /home/me/.config/code-sous/auth.json
```

Exit codes: `0` on success, also when there was no session; `1` when the file cannot be removed.

## cs fn

The `fn` group is the function lifecycle workhorse. It scaffolds new functions, runs them offline, uploads drafts, publishes immutable versions, pins aliases, invokes against the control plane, and tails activation logs. The wire format for every remote subcommand matches the request types of package [`api`](https://github.com/osvaldoandrade/sous/blob/main/api/doc.go), the v1 contract of the HTTP API.

### cs fn init

```
cs fn init <dir> [flags]
```

`cs fn init` writes a self-contained scaffold to disk: at minimum a `function.js`, a `manifest.json`, and a `README.md` derived from one of the bundled templates. Every template is a `cs-js` function; for `cs-python` and `cs-wasm`, write the directory by hand as [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly) describe. The templates are in [`internal/cli/templates/files`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/templates/files). The directory is created if missing; existing files at the same paths are overwritten. The `{{.Name}}` placeholder in each template is replaced with `filepath.Base(<name>)`, so the manifest's logical function name follows the directory the user chose. Templates are embedded into the binary via `//go:embed`; no network call or registry lookup is involved.

| Flag | Default | Description |
| --- | --- | --- |
| `--template <name>` | `http-handler` | Scaffold template name. Must match one of the names returned by `--list`. Unknown names exit `1` and list the available choices. |
| `--list` | `false` | Print the available templates (one per line, name + first non-empty README line) and exit. |

Example:

```
$ cs fn init reconcile --template scheduled-job
initialized reconcile (template=scheduled-job)
$ ls reconcile
README.md  cs.d.ts  function.js  manifest.json
```

Listing available templates:

```
$ cs fn init --list
cadence-activity	Cadence activity handler dispatched by the Cadence poller (`cs-server --roles cadence`).
codeq-consumer	codeQ consumer that processes subscribed messages with idempotent state.
http-handler	HTTP handler invoked via `cs http invoke` or `cs fn invoke` with a JSON event.
scheduled-job	Scheduled job that a schedule invokes on a fixed interval.
```

The descriptions are the first lines of the templates' READMEs, separated from the names by a tab. With `-o json`, `--list` prints an array of `{"name", "description"}` objects, and writing a scaffold prints `{"dir", "template", "files"}`.

The four templates and their default capability stanzas are summarised in [Scaffold templates](#scaffold-templates) below.

Exit codes: `0` on success; `1` for usage errors, unknown templates, or filesystem write failures.

### cs fn test

```
cs fn test [--path <dir>] [--event <file>] [flags]
```

`cs fn test` is the offline runner, for all three runtimes. It reads `manifest.json` from the target directory and, from the `runtime` the manifest names, the entry file of that runtime: `function.js` for `cs-js` (also when the manifest names no runtime), `function.py` for `cs-python`, `module.wasm` for `cs-wasm`. Only those two files go into the bundle; other files in the directory are ignored. It builds a canonical bundle with [`bundle.BuildCanonical`](https://github.com/osvaldoandrade/sous/blob/main/internal/bundle) (the same bundling step as `cs fn draft upload`), and runs it through the runner of the runtime ([`internal/runtime`](https://github.com/osvaldoandrade/sous/blob/main/internal/runtime), `internal/runtime/python`, `internal/runtime/wasm`), the same runner code the cluster's invoker uses. Its `cs.kv` keeps what the function writes only as long as the command runs, and `cs.codeq.publish` succeeds but sends nothing. The deadline is the manifest's `limits.timeoutMs`, or three seconds when the manifest gives none. The activation envelope is synthesised locally: a fresh `activation_id`, `tenant=local`, `namespace=local`, function `local` at version `1`, `principal.sub=cli`, `principal.roles=["role:app"]`, `trigger.type=api`, and an empty `trigger.source`.

| Flag | Default | Description |
| --- | --- | --- |
| `--path <dir>` | `.` | Directory that holds `manifest.json` and the entry file of the runtime. |
| `--event <file>` | (empty event `{}`) | Path to a JSON file whose decoded value is passed as the `event` argument. |

The outcome is printed as JSON in both output modes. Its fields carry the Go names of the runner's output: `Status` (`success`, `error`, `timeout`, ...), `Result` (the response the function returned, reduced to `statusCode`, `headers`, `body` and `isBase64Encoded`), `Error` (`type` and `message`), `Logs`, `Truncated`, `DurationMS`, `ResolvedCode` (the `CS_RUNTIME_*` code of a failure) and `Runtime`.

Example, with the `http-handler` template:

```
$ cs fn test --path ./reconcile --event ./fixtures/order.json
{
  "Status": "success",
  "Result": {
    "statusCode": 200,
    "headers": {
      "content-type": "application/json"
    },
    "body": "{\"ok\":true,\"event\":{\"id\":\"o_1\"}}"
  },
  "Error": null,
  "Logs": [
    "[info] {\"activation_id\":\"7e846f70-347c-4c63-b788-c7f05b248d9a\",\"name\":\"reconcile\",\"template\":\"http-handler\"}"
  ],
  "Truncated": false,
  "DurationMS": 0,
  "ResolvedCode": "",
  "Runtime": "cs-js"
}
```

When the function fails, the outcome is printed all the same, followed by `error: runtime error: <status>` on standard error.

Exit codes: `0` when the runner reports `success`; `1` when there is no `manifest.json`, the manifest is not valid JSON or names an unknown runtime, the entry file is missing, or the event file cannot be read or is not JSON; `3` when the runner reports any other status (exception, timeout, capability violation), which includes a manifest that is JSON but fails validation, such as a `handler` other than `default`.

The offline runner enforces the manifest's capability declarations with the same code as the cluster. A `cs.kv.set` on a key whose prefix is not in `capabilities.kv.prefixes` throws `CS_RUNTIME_CAPABILITY_DENIED: kv prefix not allowed` inside the function; uncaught, the run ends with `Status: "error"` and `cs fn test` exits `3`. The same holds for codeQ topics outside `capabilities.codeq.publishTopics` and for `cs.http.fetch` to a host outside `capabilities.http.allowHosts`. The local runner caps the result at 256 KiB, the error at 64 KiB and the logs at 1 MiB, which are the defaults of the invoker's `cs_invoker_pool.limits` (`max_result_bytes`, `max_error_bytes`, `max_log_bytes`; see [Configuration Reference](Operators-Configuration-Reference)).

### cs fn create

```
cs fn create <name> [flags]
```

`cs fn create` allocates the function record on the control plane before any bundle exists. It is required only the first time a function name is used in a namespace — subsequent `cs fn draft upload` calls reuse the same record. The request maps directly onto `POST /v1/tenants/{tenant}/namespaces/{namespace}/functions` with a `CreateFunctionRequest` carrying name, runtime, entry, and handler. The CLI sets the entry from the runtime: `function.js` for `cs-js`, `function.py` for `cs-python`, `module.wasm` for `cs-wasm`; the handler is `default`.

| Flag | Default | Description |
| --- | --- | --- |
| `--namespace <ns>` | `default` | Namespace to create the function in. |
| `--runtime <name>` | `cs-js` | Runtime of the function: `cs-js`, `cs-python` or `cs-wasm`. Any other value is a usage error. |

Example:

```
$ cs fn create reconcile --namespace payments
{"tenant":"acme-dev","namespace":"payments","name":"reconcile","runtime":"cs-js","entry":"function.js","handler":"default","created_at_ms":1730000000000,"deleted_at_ms":null}

$ cs fn create resize --namespace payments --runtime cs-wasm
{"tenant":"acme-dev","namespace":"payments","name":"resize","runtime":"cs-wasm","entry":"module.wasm","handler":"default","created_at_ms":1730000000000,"deleted_at_ms":null}
```

The control-plane response is printed verbatim, in both output modes. Creating a function that exists with the same runtime, entry and handler answers with the stored record; with a different runtime it fails with `CS_ALREADY_EXISTS`. Exit codes: `0` on success; `1` on usage errors; `2` when the server returns a 4xx or 5xx.

### cs fn draft upload

```
cs fn draft upload <name> [--path <dir>] [flags]
```

`cs fn draft upload` reads `manifest.json` from the directory and the entry file of the runtime the manifest names (`function.js`, `function.py` or `module.wasm`, as for [`cs fn test`](#cs-fn-test)), encodes the two files in base64 and `PUT`s them to the function's draft endpoint. Only those two files go into the draft; other files in the directory are not uploaded. The body matches `UploadDraftRequest`; the server response (the generated `draft_id`, the `sha256` and `size_bytes` of the bundle, and `expires_at_ms`) is printed verbatim so the operator can copy the `draft_id` into the subsequent `cs fn publish` call. Drafts expire on the server side after `cs_control.limits.draft_ttl_seconds` (24 hours by default); publishing an expired draft fails with `CS_VALIDATION_FAILED` (`draft expired`) and exits `2`.

| Flag | Default | Description |
| --- | --- | --- |
| `--namespace <ns>` | `default` | Target namespace. |
| `--path <dir>` | `.` | Directory that holds `manifest.json` and the entry file of the runtime. |

Example:

```
$ cs fn draft upload reconcile --namespace payments --path ./reconcile
{"draft_id":"drf_3f0c9a3e5b9d4f6a8c1e2d7b4a6f9e01","sha256":"9b1c...","size_bytes":10240,"expires_at_ms":1730086400000}
```

Exit codes: `0` on success; `1` on usage errors or when the directory has no `manifest.json`, the manifest is not valid JSON or names an unknown runtime, or the entry file is missing; `2` on server errors.

### cs fn publish

```
cs fn publish <name> --draft <id> [flags]
```

`cs fn publish` turns a draft into an immutable, numbered version and optionally pins an alias to that version atomically. The body matches `PublishVersionRequest` and carries the draft id, a `VersionConfig` (timeout and memory, when their flags are given), and a `VersionAuthz` block listing the role names allowed to invoke the function via each trigger surface. Role lists are passed as comma-separated strings on the command line and deduplicated server-side. The response includes the assigned `version` number.

The limits of the version come from the manifest unless a flag overrides them: the CLI sends `timeout_ms` and `memory_mb` only when `--timeout-ms` or `--memory-mb` is given, and never sends `max_concurrency`, and the control plane takes `limits.timeoutMs`, `limits.memoryMb` and `limits.maxConcurrency` of the manifest for each one left at `0`. A function that passes `cs fn test` with the manifest's timeout therefore gets the same timeout once published.

| Flag | Default | Description |
| --- | --- | --- |
| `--namespace <ns>` | `default` | Target namespace. |
| `--draft <id>` | (required) | Draft id returned by `cs fn draft upload`. |
| `--alias <name>` | (none) | Optional alias to set to the newly published version. Pass empty to publish without aliasing. |
| `--timeout-ms <int>` | (manifest) | Per-invocation timeout in milliseconds. Without the flag, the version takes `limits.timeoutMs` of the manifest. |
| `--memory-mb <int>` | (manifest) | Per-invocation memory ceiling in MiB. Without the flag, the version takes `limits.memoryMb` of the manifest. |
| `--invoke-http-roles <csv>` | (empty) | Roles allowed to invoke through the API (`cs fn invoke`) and the HTTP gateway: the scopes and Tikti roles of the caller's token, such as `cs:function:invoke:http`. Without any, nobody can invoke the version that way. |
| `--invoke-schedule-roles <csv>` | (empty) | Roles allowed to invoke via a schedule. A schedule invokes as `sp:cs-scheduler`, which has the roles `role:worker` and `sp:cs-scheduler`. |
| `--invoke-cadence-roles <csv>` | (empty) | Roles allowed to invoke via the Cadence poller, which invokes as `sp:cs-cadence-poller` with the roles `role:cadence` and `sp:cs-cadence-poller`. |

Example:

```
$ cs fn publish reconcile \
    --namespace payments \
    --draft drf_01H... \
    --alias prod \
    --timeout-ms 5000 \
    --memory-mb 128 \
    --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http \
    --invoke-schedule-roles role:worker \
    --invoke-cadence-roles role:cadence
{"version":17,"sha256":"9b1c...","published_at_ms":1730000000123}
```

The CLI sends no signature. An installation with `plugins.signing.required: true` refuses a publish without an `X-CS-Signature` header with `CS_SIGNATURE_MISSING`, so there a version is published through the [REST API](Developers-REST-API) with the header, as [Signing and SBOM](Managing-Functions-Signing-and-SBOM) describes. With the default, `required: false`, a publish without a signature is accepted.

Exit codes: `0` on success; `1` for usage errors (no name, no `--draft`); `2` for server errors, including `CS_VALIDATION_FAILED` for a draft that has expired or was already published.

The two-step pattern (upload draft, then publish) is intentional: it allows the operator to inspect the bundle digest, scan the draft for secrets, and route the version through review gates before the version becomes immutable and aliasable. For tight feedback loops the same operator may run `cs fn draft upload` followed immediately by `cs fn publish --alias prod`, which composes into a single atomic-from-the-traffic's-perspective promotion: the new version is created and the alias swap happens in one control-plane request, so concurrent invokers observe either the old version (if they resolved the alias before publish) or the new one (if they resolved after) — never an intermediate state. The maximum concurrency of the version is `limits.maxConcurrency` of the manifest; a different value requires a direct `PublishVersionRequest` against the REST endpoint. See [Functions: draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias) for the draft / version / alias state machine and the invariants `cs fn publish` upholds.

### cs fn alias set

```
cs fn alias set <name> <alias> --version <n> [flags]
```

`cs fn alias set` pins an alias to an existing version, replacing whatever the alias previously pointed at. Alias swaps are atomic at the control plane: a concurrent invoker that resolves the alias mid-swap observes either the old or the new version, never a torn or empty value. Use this command for blue/green promotion of an already-published version; the combined `cs fn publish --alias` flow is shorthand for "publish version N and atomically point `<alias>` at it in a single request".

| Flag | Default | Description |
| --- | --- | --- |
| `--namespace <ns>` | `default` | Target namespace. |
| `--version <int>` | (required, > 0) | Version number the alias should resolve to. |

Positional arguments: `<function>` followed by `<alias>`.

Example:

```
$ cs fn alias set reconcile prod --namespace payments --version 17
{"alias":"prod","version":17,"updated_at_ms":1730000000456}
```

Promotion from one alias to another is this command: read the version the first alias points at (`GET .../functions/{name}/aliases`, or the `aliases` of `GET .../functions/{name}`) and set the second alias to it. [Promote Through Aliases](Tutorial-Promote-Through-Aliases) walks through it.

Exit codes: `0` on success; `1` on usage errors; `2` on server errors (including unknown function, unknown version, or alias-format violations).

### cs fn invoke

```
cs fn invoke <name>@<alias|version> [flags]
```

`cs fn invoke` issues a synchronous or asynchronous invocation against the control plane's REST surface. The function reference is parsed from a single positional argument shaped as `<function>@<alias-or-version>`: a numeric suffix is treated as a version pin, anything else as an alias. The body matches `InvokeAPIRequest`; the response is the unmodified JSON returned by the control plane, which carries the activation id and (for synchronous mode) the function's result. In synchronous mode the control plane hands the invocation straight to an invoker and waits for it; in asynchronous mode it puts the invocation on the codeQ topic `cs.invoke`, from which an invoker takes it, and the outcome is read from the activation later.

| Flag | Default | Description |
| --- | --- | --- |
| `--namespace <ns>` | `default` | Target namespace. |
| `--event <file>` | (empty event `{}`) | Path to a JSON file used as the `event` argument. |
| `--mode <sync\|async>` | `sync` | Invocation mode. `sync` blocks until the function returns; `async` returns once the invocation is queued. |

Example (synchronous, alias-pinned):

```
$ cs fn invoke reconcile@prod --namespace payments --event ./fixtures/order.json
{"activation_id":"a7e1c1f0-...","duration_ms":12,"error":null,"result":{"statusCode":200,"body":"{\"ok\":true}"},"status":"success"}
```

Example (version-pinned, async):

```
$ cs fn invoke reconcile@17 --namespace payments --mode async
{"activation_id":"a7e1c1f0-...","status":"queued"}
```

A synchronous invocation that finds the invoker at a limit is refused with `429 CS_TENANT_INFLIGHT_LIMIT` or `429 CS_CONCURRENCY_LIMIT`: the function did not run and the command may be repeated. An asynchronous invocation is never refused for lack of room; it waits on the queue, and a failed attempt is repeated when the retry policy of the installation allows it (see [Retries and dead letters](Managing-Functions-Retries)).

The control plane answers a synchronous invocation whose function ran with `200`, whatever the outcome, and the `status` of the activation tells it: `success`, `error` or `timeout`. The command prints that answer either way; when the status is `error` or `timeout`, it then reports `error: the function failed: activation <id> ended with status <status>` on standard error, with the function's error as the `cause:`, and exits `3`. An asynchronous invocation answers `queued` and exits `0`; its outcome is read from the activation later.

Exit codes: `0` when the function succeeded, or was queued with `--mode async`; `1` on usage errors (malformed ref, missing event file); `2` on server errors; `3` when the function ran and ended with status `error` or `timeout`.

### cs fn logs

```
cs fn logs --activation <id> [flags]
```

`cs fn logs` tails activation logs by fetching cursor-paginated chunks from `GET /v1/tenants/{tenant}/activations/{id}/logs`. Without `--follow` it prints the page of chunks available at call time and exits. With `--follow` it polls the control plane on a configurable interval until the user issues SIGINT/SIGTERM; the interval doubles up to two seconds when polls return empty and resets as soon as data flows again. `--activation` is required: the CLI does not list activations yet, so the id comes from the answer of `cs fn invoke`, from `GET /v1/tenants/{tenant}/activations?namespace=<ns>&function=<name>` (`cs http invoke` sends it), or from the activation tree (`GET /v1/tenants/{tenant}/activations/{id}/tree`, see [REST API](Developers-REST-API)) of a parent activation. `--function` is accepted but does not replace `--activation`.

| Flag | Default | Description |
| --- | --- | --- |
| `--activation <id>` | (required for now) | Activation id to tail. |
| `--function <ref>` | (none) | Function reference (`name` or `name@alias`); informational pending per-function listing. |
| `--namespace <ns>` | `default` | Namespace (forward-compatibility with per-function listing). |
| `--follow` | `false` | Tail new chunks instead of exiting after the first page. |
| `--since <duration>` | (none) | Drop activations whose `start_ms` is older than `<duration>` ago. Accepts any Go `time.ParseDuration` value (e.g. `30s`, `5m`, `1h`). |
| `--format <pretty\|json\|compact>` | `pretty` | Output format. |
| `--poll-interval <duration>` | `1s` | Initial polling interval in `--follow` mode. |
| `--limit <n>` | `100` | Maximum chunks per request (1-500). |
| `--api-url <url>` | (auth config) | Override the control-plane URL from `auth.json`. |

Output formats:

- `pretty`: `<rfc3339> <LEVEL> <short-activation-id> <message>`; ANSI colours per level when stdout is a TTY and `NO_COLOR` is unset. Log chunks carry no time of their own, so the time is when the line is printed.
- `json`: one chunk per line as JSON with `sequence`, `activation_id`, `level`, `message`, `raw`. Safe for `jq` pipelines. `-o json` is the same as `--format json`; `-o json` together with `--format compact` is a usage error.
- `compact`: `[<level>] <message>`; strips timestamps for log scraping.

Examples:

```
# Print existing logs and exit.
$ cs fn logs --activation a7e1c1f0-...

# Follow a running activation; Ctrl-C exits 0.
$ cs fn logs --activation a7e1c1f0-... --follow

# Emit NDJSON for tooling.
$ cs fn logs --activation a7e1c1f0-... --format json | jq -r '.message'

# Drop activations older than 30s.
$ cs fn logs --activation a7e1c1f0-... --since 30s
```

Errors include a `next step:` hint where applicable; e.g., calling `cs fn logs --function reconcile@prod` without `--activation` exits with a hint pointing the user at `cs fn invoke` to obtain an activation id.

Exit codes: `0` on clean exit (including `Ctrl-C` in `--follow` mode); `1` on usage errors; `2` on server errors during the fetch loop.

## cs http

### cs http invoke

```
cs http invoke <path> [flags]
```

`cs http invoke` is an authenticated `curl` substitute: it sends a request to a path of the session's control-plane URL (`api_url`) with the session's bearer token and `Content-Type: application/json`, and prints the status code plus the response body. It reaches any route of the control plane, including those the CLI has no command for, such as reading a function or an activation.

The HTTP gateway (`/v1/web/{tenant}/{namespace}/{function}/{alias}`) listens on an address of its own (`cs_http_gateway.http.addr`, `:8081` by default), which the session does not know, so `cs http invoke` does not reach it. Call the gateway with `curl` and the token of the session, as [HTTP Invoke Path](Event-Sources-HTTP) shows: `curl -H "Authorization: Bearer $(cs auth token)" http://localhost:8081/v1/web/...`.

| Flag | Default | Description |
| --- | --- | --- |
| `-X <method>` | `POST` | HTTP method. |
| `-d <data>` | (empty body) | Request body. Prefix with `@` to read from a file (e.g. `-d @event.json`). |

Positional argument: the request path, with an optional query, such as `/v1/auth/whoami` or `/v1/tenants/acme-dev/activations/<id>/logs?limit=10`. It is a path below `api_url`: when `api_url` has a path of its own, such as `https://sous.example.com/api`, the request path is added to it, and a path without a leading `/` is read as if it had one. The request always goes to the scheme and host of `api_url`, so the token is sent nowhere else: a URL (`https://host/x`), a network path (`//host/x`), an empty path or a bare query is refused with exit code `1` before anything is sent.

Example:

```
$ cs http invoke /v1/tenants/acme-dev/namespaces/payments/functions/reconcile -X GET
status=200
{"aliases":[{"alias":"prod","version":17,"updated_at_ms":1730000000456}],"function":{"tenant":"acme-dev","namespace":"payments","name":"reconcile",...},"latest_version":{...}}
```

With `-o json` the command prints `{"status": <code>, "body": <the body>}`, with the body as JSON when it is JSON and as a string otherwise.

Exit codes: `0` on `2xx`/`3xx`; `1` on local errors (cannot read `-d @file`, a path that is not a path of the API); `2` on response status `>= 400`.

## cs schedule

The `schedule` group manages [schedules](Event-Sources-Schedule). Two subcommands are wired today: `create` registers a new schedule, `delete` removes one.

### cs schedule create

```
cs schedule create <name> --fn <name>@<alias|version> [flags]
```

`cs schedule create` builds a `CreateScheduleRequest` with `overlap_policy=skip`, a function reference parsed from `--fn` in the same `function@alias-or-version` shape used by `cs fn invoke`, and an interval given in seconds. An optional `--payload` file supplies the JSON event delivered with each tick. The control plane registers the schedule as a rule on codeQ, whose cron produces the ticks, and then stores the record; the first tick comes at the first slot of the rule, not at creation. Cron schedules, timezones and jitter are not exposed by the CLI; they are set with a direct call to the [REST API](Developers-REST-API).

| Flag | Default | Description |
| --- | --- | --- |
| `--namespace <ns>` | `default` | Target namespace. |
| `--fn <ref>` | (required) | `function@alias-or-version` reference invoked on each tick. |
| `--every <seconds>` | `30` | Tick interval, in seconds. |
| `--payload <file>` | (none) | JSON file used as the tick event payload. |

Positional argument: schedule name.

Example:

```
$ cs schedule create reconcile_30s --namespace payments --every 30 --fn reconcile@prod --payload ./payload.json
{"tenant":"acme-dev","namespace":"payments","name":"reconcile_30s","every_seconds":30,"overlap_policy":"skip","ref":{"function":"reconcile","alias":"prod"},"payload":{"source":"cli"},"enabled":true,"created_at_ms":1766016000000,"kind":"interval"}
```

Exit codes: `0` on success; `1` on usage errors and payload-read failures; `2` on server errors.

### cs schedule delete

```
cs schedule delete <name> [flags]
```

`cs schedule delete` removes the named schedule from the namespace. A schedule that does not exist, including one deleted before, is the server's `404 CS_NOT_FOUND`, which the command reports as an error, so scripts see accidental double-deletes.

| Flag | Default | Description |
| --- | --- | --- |
| `--namespace <ns>` | `default` | Target namespace. |

Positional argument: schedule name.

Example:

```
$ cs schedule delete reconcile_30s --namespace payments
```

The control plane answers a delete with `204 No Content`, so the command
prints an empty line.

Exit codes: `0` on success; `1` on usage errors; `2` on server errors.

## cs cadence

### cs cadence worker create

```
cs cadence worker create <name> --domain <d> --tasklist <t> --worker-id <w> --activity <type>=<name>@<alias> [flags]
```

`cs cadence worker create` registers a [Cadence](Event-Sources-Cadence-Activities) `WorkerBinding` that maps an `ActivityType` to a SOUS function reference. The Cadence poller (the `cadence` role of `cs-server`) dispatches matching activity tasks to the bound function until the binding is deleted or replaced. Worker bindings live per-tasklist and per-domain; the request matches `CreateWorkerBindingRequest`. A binding made this way is an activity binding with one activity type, `pollers.activity` 8, `limits.max_inflight_tasks` 256 and the `json` codecs. A binding with several activity types, a workflow binding (`"kind": "workflow"`, see [Cadence Workflows](Event-Sources-Cadence-Workflows)), other codecs, and reading, changing or deleting bindings go through the [REST API](Developers-REST-API#110-cadence-worker-bindings), for example with `cs http invoke`.

| Flag | Default | Description |
| --- | --- | --- |
| `--namespace <ns>` | `default` | Target namespace. |
| `--domain <name>` | (required) | Cadence domain. |
| `--tasklist <name>` | (required) | Cadence tasklist polled by this worker. |
| `--worker-id <id>` | (required) | Stable identifier for this worker process; aids debugging when multiple workers serve the same tasklist. |
| `--activity <map>` | (required) | One mapping shaped as `ActivityType=function@alias-or-version`. The flag takes one string: given twice, the second replaces the first. |

Positional argument: worker binding name.

Example:

```
$ cs cadence worker create payments-activities \
    --namespace payments \
    --domain payments \
    --tasklist payments-activities \
    --worker-id cs-payments-01 \
    --activity SousInvokeActivity=reconcile@prod
{"tenant":"acme-dev","namespace":"payments","name":"payments-activities","domain":"payments","tasklist":"payments-activities","worker_id":"cs-payments-01","activity_map":{"SousInvokeActivity":{"function":"reconcile","alias":"prod"}},"pollers":{"activity":8},"limits":{"max_inflight_tasks":256},"enabled":true,"kind":"activity"}
```

The CLI pre-fills `pollers.activity=8` and `limits.max_inflight_tasks=256` (see [`cmd/cs-cli/main.go`](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli/main.go)). A binding with several activity types, or with other poller and in-flight values, is created with a direct call to `POST /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers` (see [REST API](Developers-REST-API)), whose `activity_map` takes any number of entries.

Exit codes: `0` on success; `1` on usage errors (malformed activity map or function reference); `2` on server errors.

## cs doctor

```
cs doctor [flags]
```

`cs doctor` runs an ordered set of probes against the local environment and reports a pass/warn/fail status for each. It is the first thing to run when any other `cs` command fails unexpectedly — the report localises the fault to one of four buckets (auth config, control-plane connectivity, runtime parity, config-directory writability) and prints a remediation hint.

Probes (in order):

1. **auth** — a session is stored and can be used: `auth.json` exists and is valid, and its token has not expired. For a session with an API key, a token that is about to expire is renewed first, as before any other command.
2. **control-plane** — `GET <api_url>/healthz` returns 2xx within the timeout.
3. **runtime** — the `cs-js` runtime built into the CLI runs the `http-handler` template through the same runner as `cs fn test`. The `cs-python` and `cs-wasm` runners are not probed.
4. **config-dir** — the user config directory (see [Config file location](#config-file-location)) is writable.

| Flag | Default | Description |
| --- | --- | --- |
| `--api-url <url>` | (auth config) | Override the control-plane URL from `auth.json`. |
| `--json` | `false` | Emit a machine-readable report; the same as `-o json`. |
| `--timeout-ms <ms>` | `2000` | HTTP probe timeout in milliseconds. |

Example (healthy stack):

```
$ cs doctor
check          status  detail
auth           pass    tenant=acme-dev api_url=http://localhost:8080
control-plane  pass    GET http://localhost:8080/healthz -> 200
runtime        pass    cs-js canary executed successfully
config-dir     pass    /home/me/.config/code-sous
```

Example (control plane unreachable):

```
$ cs doctor --api-url http://localhost:65535
check          status  detail
auth           pass    tenant=acme-dev api_url=http://localhost:8080
control-plane  fail    Get "http://localhost:65535/healthz": dial tcp ... — control plane unreachable at http://localhost:65535 — start `./bin/cs-server` or pass `--api-url`
runtime        pass    cs-js canary executed successfully
config-dir     pass    /home/me/.config/code-sous
error: doctor: control-plane probe failed
next step: control plane unreachable at http://localhost:65535 — start `./bin/cs-server` or pass `--api-url`
$ echo $?
2
```

Example (JSON):

```
$ cs doctor --json
{
  "checks": [
    {"name":"auth","status":"pass","detail":"tenant=acme-dev api_url=http://localhost:8080"},
    {"name":"control-plane","status":"pass","detail":"GET http://localhost:8080/healthz -> 200"},
    {"name":"runtime","status":"pass","detail":"cs-js canary executed successfully"},
    {"name":"config-dir","status":"pass","detail":"/home/me/.config/code-sous"}
  ]
}
```

Every probe runs even when an earlier one fails. The exit code follows the first failed probe in the order above: `0` when all checks pass, `1` for an `auth` or `config-dir` failure, `2` for a `control-plane` failure, `3` for a `runtime` failure. Without a session, for example, `cs doctor` exits `1` even when the control plane is also down.

## cs version

```
cs version [flags]
```

`cs version` prints one line: `cs`, the version of the binary, and in parentheses its commit, when it was built and with which Go. `cs --version` does the same. With `-o json` it prints an object with the fields `version`, `commit`, `date`, `modified` (whether the build had uncommitted changes) and `go`.

```
$ cs version -o json
{
  "version": "v0.2.36",
  "commit": "0338fd03d2c1e59070cad26055584428807c5473",
  "date": "2026-12-18T14:00:48Z",
  "modified": false,
  "go": "go1.26.12"
}
```

Exit code: `0`.

## cs help

```
cs help [<command>] [flags]
```

`cs help` shows the commands, or the usage and flags of one: `cs help fn publish` prints the same as `cs fn publish --help`. With `-o json` it prints every command, or the one named, as objects with the fields `command`, `usage`, `summary` and `flags` (each flag with `name`, `short`, `type`, `default` and `usage`).

```
$ cs help fn alias set
Usage: cs fn alias set <name> <alias> --version <n> [flags]

Point an alias at a version.

Flags:
      --namespace string   Namespace (default "default")
  -o, --output string      Output format: text or json (default "text")
      --version int        Version
```

Exit codes: `0`; `1` for an unknown command.

## Scaffold templates

`cs fn init` ships four scaffolds, each embedded under [`internal/cli/templates/files`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/templates/files). Every scaffold passes `cs fn test` against an empty event out of the box; capability stanzas in `manifest.json` are tuned to the trigger surface and follow the contracts in [Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).

| Template | Trigger surface | KV prefix | codeQ topics | HTTP allow-hosts | Timeout / memory |
| --- | --- | --- | --- | --- | --- |
| `http-handler` (default) | HTTP gateway (`http`) or `cs fn invoke` (`api`) | `ctr:` | `jobs.*` | `api.example.com` | 3000 ms / 64 MiB |
| `scheduled-job` | Schedule (`schedule`) | `job:` | `jobs.scheduled.*` | (none) | 60000 ms / 64 MiB |
| `cadence-activity` | Cadence poller (`cadence`) | `act:` | `cadence.activity.*` | `api.example.com` | 30000 ms / 128 MiB |
| `codeq-consumer` | codeQ subscription (`subscription`) | `idem:` | `consumer.*` | (none) | 10000 ms / 64 MiB |

### http-handler

The default scaffold returns a JSON HTTP response envelope (`statusCode`, `headers`, `body`, `isBase64Encoded`) and logs a structured event. It assumes the function is reachable via the HTTP gateway; the manifest grants `kv` access under the `ctr:` prefix, `codeq` publish access on `jobs.*`, and outbound HTTP to `api.example.com` with a 1500 ms timeout. The README walks through the request/response shape and the `ctx` envelope; see [HTTP Invoke Path](Event-Sources-HTTP) for the gateway contract.

### scheduled-job

The scheduled-job scaffold targets [schedules](Event-Sources-Schedule). It writes an idempotency anchor to `kv` under `job:last`, publishes a `jobs.scheduled.tick` event on codeQ, and returns a minimal success envelope. The README includes the `cs schedule create` invocation that wires it up. The handler is deliberately robust to being run via `cs fn test`, where `ctx.trigger.type` is `"api"`; the template only assumes the schedule trigger semantics, never asserts on them, so the offline test still passes.

### cadence-activity

The cadence-activity scaffold targets the [Cadence Integration](Event-Sources-Cadence-Activities) poller. The handler calls `cs.cadence.heartbeat` only when `ctx.trigger.type === "cadence"` so that the same code runs cleanly under `cs fn test`. The manifest grants `kv` access under `act:`, `codeq` publish on `cadence.activity.*`, and outbound HTTP to `api.example.com` with a 5000 ms timeout to accommodate downstream calls within an activity. The README documents the `cs cadence worker create` binding step.

### codeq-consumer

The codeq-consumer scaffold targets a codeQ subscription. It implements idempotency by checking a `cs.kv` key under `idem:` keyed on `event.id` (falling back to `ctx.activation_id`); on first sight it writes the dedup key with a 24h TTL, publishes a `consumer.processed` event, and returns success. Repeat deliveries observe the dedup key and short-circuit with `{deduped: true}`. The README documents the subscription wiring stub.

### Authoring custom templates

Templates are embedded into the binary at build time via `//go:embed all:files`. To author a new scaffold, drop a new directory under [`internal/cli/templates/files`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/templates/files) containing at least `function.js`, `manifest.json`, and a `README.md` whose first non-empty line will surface as the description in `cs fn init --list`. Any `{{.Name}}` placeholder is substituted with `filepath.Base(<scaffold-target>)` at render time; no other templating directives are supported, by design — the scaffolds are meant to be lightly parameterised stubs, not Helm-style generators. A unit test in [`cmd/cs-cli/templates_test.go`](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli/templates_test.go) iterates every shipped template through the same `cs fn test` runner used at runtime, which catches regressions where a template's manifest or handler drifts out of sync.

## End-to-end example

The following session combines the subcommands above into a single reproducible flow. It assumes the local stack of [Getting Started](Developers-Getting-Started): a control plane reachable at `http://localhost:8080`, and the API key of the tenant `acme-dev` that `make stack-up` wrote to `.stack/run/sous-acme-dev.credential`.

```
# 1. One-time setup — log in with the API key of the tenant.
$ cs auth login --api-url http://localhost:8080 --credential-file .stack/run/sous-acme-dev.credential
logged in to http://localhost:8080 as apikey:ak_x7k2mqp4wnd5rtv3hjlc (tenant acme-dev)
saved the session to /home/me/.config/code-sous/auth.json

# 2. Scaffold a new function from the default http-handler template.
$ cs fn init reconcile
$ ls reconcile
README.md  cs.d.ts  function.js  manifest.json

# 3. Run it offline to confirm the runtime accepts it.
$ cs fn test --path reconcile
{ "Status": "success", ... }

# 4. Allocate the function record on the control plane.
$ cs fn create reconcile --namespace payments
{"tenant":"acme-dev","namespace":"payments","name":"reconcile","runtime":"cs-js","entry":"function.js",...}

# 5. Upload the bundle as a draft.
$ cs fn draft upload reconcile --namespace payments --path ./reconcile
{"draft_id":"drf_3f0c...","sha256":"...","size_bytes":...,"expires_at_ms":...}

# 6. Publish an immutable version pointed at by the `prod` alias.
$ cs fn publish reconcile --namespace payments --draft drf_3f0c... --alias prod \
    --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http
{"version":1,"sha256":"...","published_at_ms":...}

# 7. Invoke it synchronously and capture the activation id.
$ cs fn invoke reconcile@prod --namespace payments
{"activation_id":"a7e1c1f0-...","duration_ms":...,"error":null,"result":...,"status":"success"}

# 8. Tail the activation logs.
$ cs fn logs --activation a7e1c1f0-... --format compact
[info] {"template":"http-handler","name":"reconcile","activation_id":"a7e1c1f0-..."}
```

The same eight steps mapped onto raw REST calls are documented in [Use Cases: Local Dev, Publish, Promote](Tutorial-Local-Dev-to-Publish).

## Configuration

### Config file location

| Platform | Path |
| --- | --- |
| Linux (XDG) | `$XDG_CONFIG_HOME/code-sous/auth.json` |
| Linux (fallback) | `$HOME/.config/code-sous/auth.json` |
| macOS | `$HOME/Library/Application Support/code-sous/auth.json` |
| Windows | `%AppData%\code-sous\auth.json` |

The path is resolved through Go's `os.UserConfigDir`; see [`authPath` in cmd/cs-cli/auth.go](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli/auth.go) for the canonical implementation. The directory is created with mode `0700`. The file is written with mode `0600` and replaced in one step: the CLI writes a temporary file in the same directory and renames it, so a command that runs at the same time reads either the old session or the new one.

### File schema

The file is the session that `cs auth login` stores. After a login with an API key it looks like this:

```json
{
  "api_url": "http://localhost:8080",
  "tenant": "acme-dev",
  "token": "eyJhbGciOiJSUzI1NiIsImtpZCI6...",
  "token_expires_at": 1797559819,
  "token_url": "http://127.0.0.1:18081/v1/oauth2/token",
  "credential": "tk_..."
}
```

| Field | Meaning |
| --- | --- |
| `api_url` | Control-plane URL given at login. |
| `tenant` | Tenant of the session, as the control plane read it from the token. |
| `token` | Access token that the commands send to Sous. |
| `token_expires_at` | When `token` expires, in Unix seconds. |
| `token_url` | Where Tikti exchanges the key for access tokens. Absent in a session created with `--token`. |
| `credential` | The Tikti API key, in clear text. Absent in a session created with `--token`. |

The key is stored in clear text and is protected only by the mode of the file: whoever can read the file can act as the key until it expires or is revoked in Tikti. `cs auth logout` deletes the file.

At load time `api_url` and `tenant` are required, and so is `token` or `credential`; a `credential` needs its `token_url`. A file that breaks these rules is rejected with `invalid auth config`, and a file that is not JSON with `the stored session at <path> is not valid JSON`. Both make the command exit `1` with a `next step:` hint to run `cs auth login` again.

### Environment variables

| Variable | Effect |
| --- | --- |
| `CS_CREDENTIAL` | Tikti API key for `cs auth login`, used when neither `--credential-file` nor `--token` is given. |
| `CS_TOKEN` | Access token for `cs auth login`, used when neither `--token` nor `--credential-file` is given and `CS_CREDENTIAL` is not set. |
| `XDG_CONFIG_HOME` | Overrides the base directory for `auth.json` on Linux. |
| `HOME` | Used by `os.UserConfigDir` when `XDG_CONFIG_HOME` is unset. |
| `NO_COLOR` | Disables ANSI colour codes in `cs fn logs` pretty output. |

Only `cs auth login` reads `CS_CREDENTIAL` and `CS_TOKEN`; every other command uses the stored session. The CLI deliberately does not source the API URL or tenant from environment variables; both come from `auth.json` so that scripts cannot accidentally publish to the wrong cluster by leaking a single shell variable. To target multiple environments, run `cs auth login` once per environment and switch by re-running it, or give each environment its own configuration directory (see [Tips for scripting](#tips-for-scripting)); the CLI has no profiles.

## Exit codes

The CLI uses a small, stable exit-code vocabulary defined in [`cmd/cs-cli/errors.go`](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli/errors.go):

| Code | Meaning |
| --- | --- |
| `0` | Success. |
| `1` | Usage or configuration error: missing/invalid flags, an unknown command, no session or a malformed one, a function directory that cannot be read, an API key that Tikti refuses, or a token that Sous refuses at login. |
| `2` | Server error: the control plane answered 4xx/5xx, or the control plane or Tikti cannot be reached (`could not reach the control plane at <url>`). |
| `3` | Runtime error: the function ran and failed. The local runtime of `cs fn test` (or the `cs-js` probe of `cs doctor`) reported a non-success status (timeout, capability violation, uncaught error in user code), or the activation of `cs fn invoke` ended with status `error` or `timeout`. |

Errors are rendered in a three-line shape so users and agents can extract the actionable hint without parsing free-form prose:

```
error: <one-line summary>
cause: <wrapped error>
next step: <action the user should take>
```

The `error:` line always comes; `cause:` and `next step:` come when the CLI knows them. All of it goes to standard error. For example, a login while the control plane is down reports, and exits `2`:

```
error: could not reach the control plane at http://localhost:8080
cause: Get "http://localhost:8080/v1/auth/provider": dial tcp [::1]:8080: connect: connection refused
next step: check --api-url and that the Sous server (cs-server) is running at http://localhost:8080
```

## Not available

Older notes and planning documents name some commands that the CLI does not have. None of them exists, and `cs help` does not list them. For each, this is what to use instead:

- Listing the functions of a namespace: there is no command and no API route for it. Read one function by name with `GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}` (for example through `cs http invoke`).
- Listing the activations of a function: there is no command and no API route for it. `cs fn logs` therefore takes the activation id, which `cs fn invoke` prints.
- Promoting from one alias to another: use [`cs fn alias set`](#cs-fn-alias-set) with the version the first alias points at.
- Checking a workflow bundle for determinism: there is no command. The scanner is described in [Determinism Linter](Development-Tools-Determinism-Linter).

## Tips for scripting

- Use `-o json` rather than parsing text: every command takes it, and `cs help -o json` describes every command and flag.
- Use the JSON output of `cs doctor --json` to gate CI jobs on local environment health rather than parsing the table format.
- Pipe `cs fn logs --format json` through `jq` to extract specific levels (`jq 'select(.level=="error")'`) or to enrich downstream observability tooling.
- The exit-code vocabulary is intentionally narrow so shell scripts can distinguish a server failure (`2`, which includes a control plane that cannot be reached) from a usage fault (`1`) and a function that failed (`3`), and retry only the former (see [Exit codes](#exit-codes)).
- The session is stored per user, not per shell. Treat `cs auth login` as a one-time setup per environment: a session created with an API key renews its own tokens, so log in again only when the key is replaced or revoked.
- For ephemeral or build-bot environments, give each job its own session: set `XDG_CONFIG_HOME` to a per-job directory and run `cs auth login --api-url <url>` with the API key in `CS_CREDENTIAL`. The key then never appears in argv, and the session file, which holds the key, goes away with the job's directory. `XDG_CONFIG_HOME` applies on Linux; on macOS the directory follows `HOME`.
- To call the REST API from a script, take the token from the session: `curl -H "Authorization: Bearer $(cs auth token)" ...`.
- Every remote command of `cs` is one call of the [REST API](Developers-REST-API) and is reproducible with `curl` against the documented endpoints; this is the recommended path for SDKs and language-specific tooling. The API has routes the CLI has no command for, such as reading a function or an activation; `cs http invoke` reaches them.

## See also

- [REST API](Developers-REST-API) — the wire protocol every remote `cs` command maps onto.
- [Get Started](Developers-Getting-Started) — end-to-end walk-through that exercises `auth`, `fn init`, `fn test`, `fn draft upload`, and `fn publish`.
- [Functions: draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias) — semantic backdrop for draft/version/alias.
- [Functions: the activation](Programming-Model-Functions#the-activation-the-durable-record) — what `cs fn invoke` and `cs fn logs` operate against.
- [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python), [WebAssembly](Creating-Functions-WebAssembly) — the runtimes that `cs fn test` and the cluster's invoker run.
- [Schedule](Event-Sources-Schedule) — what `cs schedule create` and `cs schedule delete` manage.
- [Cadence Integration](Event-Sources-Cadence-Activities) — backend for `cs cadence worker create`.
- [IAM with Tikti](Enabled-Services-Tikti-IAM) — token issuance and role model surfaced to `cs auth` and the `--invoke-http-roles`, `--invoke-schedule-roles` and `--invoke-cadence-roles` flags of `cs fn publish`.
- [Error Model](Reference-Error-Codes) — wire-level error codes returned by the control plane (mapped to exit `2`).
