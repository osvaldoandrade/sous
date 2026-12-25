# Developers: CLI

`cs` is the command line of Sous. It is one static Go binary, built from [`cmd/cs-cli`](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli), and a thin shell over the Go SDK, package [`client`](https://github.com/osvaldoandrade/sous/blob/main/client): each command is a call, or a few, of the SDK, which sends the requests of the [REST API](Developers-REST-API). Only `cs fn test` is more than that: it runs a function on this machine, with `--stack` on the storage and the queue of an installation, and a `cs-python` function needs a `python3` on the `PATH` for it.

This page tells how to use `cs`. [Reference: CLI](Reference-CLI) lists every command and flag; it is generated from the commands, as `cs <command> --help` prints them, so it cannot disagree with them. The CLI itself lives in [`internal/cli`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli).

## The commands

The commands follow the services of the SDK one to one:

| Command | Does | SDK service |
| --- | --- | --- |
| `cs auth login`, `whoami`, `token`, `logout` | Log in with a Tikti API key, show the session and where its credential is kept, print a token, log out. | `Auth` |
| `cs profile list`, `show`, `use`, `delete` | List the profiles, show one, choose the one in use, delete one. | none: local |
| `cs fn init`, `cs fn test` | Write a new function from a template; run it on this machine, offline or on the services of a stack. | none: local |
| `cs fn create`, `get`, `list`, `delete` | Manage the functions of the namespace. | `Functions` |
| `cs fn deploy` | Create the function of a directory if needed, upload it and publish it. | `Functions.Deploy` |
| `cs publish` | Upload the code of a function that exists and publish it as its next version, signed with `--sign-key`. | `Functions.Get`, `Functions.Deploy` |
| `cs fn versions`, `cs fn sbom`, `cs fn rollback` | List and read versions, print an SBOM, point an alias back. | `Versions`, `Aliases` |
| `cs alias set`, `get`, `list`, `delete` | Point the aliases of a function at its versions. | `Aliases` |
| `cs invoke` | Run a function, synchronously or with `--async --wait`. | `Invocations` |
| `cs http` | Send an HTTP request to a function through the gateway. | `Invocations.HTTP` |
| `cs activation get`, `list`, `tree` | Read the runs of functions. | `Activations` |
| `cs logs` | Print the log of an activation, or follow it with `--follow`. | `Logs` |
| `cs schedule`, `cs subscription`, `cs worker` | Run functions on schedules, codeQ topics and Cadence task lists. | `Schedules`, `Subscriptions`, `Workers` |
| `cs egress`, `cs audit`, `cs signing-key` | The egress policy, the audit history and the signing keys of the tenant. | `Egress`, `Audit`, `SigningKeys` |
| `cs namespace list`, `cs info` | The namespaces of the tenant, and what the server is. | `Namespaces`, `Info` |
| `cs doctor` | Check the profile, the server, Tikti and what `cs fn test` needs. | `Health`, `Info`, `Auth` |
| `cs completion`, `cs version` | Shell completion, and the version of `cs`. | none |

`cs cadence worker` and `cs codeq subscription` are the same commands as `cs worker` and `cs subscription`, under the names they had before. A test holds every operation of the [OpenAPI document](Developers-REST-API) but the metrics and the document itself to a command that calls it.

`cs --help` and `cs <command> --help` print the usage, the flags and the examples of a command. `cs completion bash` (or `zsh`, `fish`, `powershell`) prints the completion script of a shell; `cs completion bash --help` says where to put it.

Function references are written `<function>@<alias>` or `<function>@<version>`: `reconcile@prod` runs what the alias `prod` points at, `reconcile@17` runs version 17.

## A session, from a blank directory to a log

With the local stack of [Getting Started](Developers-Getting-Started) running, a control plane at `http://localhost:8080`, and the API key that `make stack-up` wrote:

```bash
# Log in once: the profile keeps the session, and renews its token.
cs auth login --api-url http://localhost:8080 --credential-file .stack/run/sous-acme-dev.credential

# Write a function and run it here.
cs fn init reconcile
cs fn test reconcile --data '{"id":"o_1"}'

# Create it, upload it and publish it as a version that prod points at.
cs fn deploy reconcile --alias prod --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http

# Run it, and read its log.
cs invoke reconcile@prod --data '{"id":"o_1"}'
cs logs <activation-id>
```

`cs fn deploy` is the short way. `cs fn create`, then `cs publish`, which uploads a draft and publishes it, do the same in two steps.

## Profiles

`cs auth login` stores a profile: where its requests go, and how it proves who it is. Several profiles live side by side, one per installation or tenant. A command uses the first of: the profile of `--profile <name>`, that of `CS_PROFILE`, the one `cs profile use` chose, and `default`.

```bash
cs auth login --profile prod --api-url https://sous.example.com --credential-file ~/keys/acme-prod
cs fn list --profile prod
CS_PROFILE=prod cs invoke reconcile@prod
cs profile use prod        # prod from now on, without --profile
cs profile list            # the profile in use is marked *
cs profile show            # where it goes, what credential it has and where, never the credential
cs profile delete staging  # the profile and its credential
```

The files are in the directory `sous` of the user's configuration directory, which Go's `os.UserConfigDir` gives:

| Platform | Directory |
| --- | --- |
| Linux | `$XDG_CONFIG_HOME/sous`, or `$HOME/.config/sous` |
| macOS | `$HOME/Library/Application Support/sous` |
| Windows | `%AppData%\sous` |

- `config.json` keeps, for each profile, `api_url`, `gateway_url`, `tenant`, `namespace` and `token_url`, `credential_store` for a profile of the keychain, and the profile in use, `current_profile`. It holds no secret.
- `credentials.json` keeps, for each profile of the file store, `api_key`, `token` and `token_expires_at`. It is readable by the user alone (mode `0600`), and so is the directory (`0700`).

Both files are replaced in one step: `cs` writes a new file next to the old one and renames it, so a command that runs at the same time reads either. In `credentials.json` the key is stored in clear text and protected by the mode of the file only; the keychain store below keeps it out of every file. `cs auth logout` removes the credential of the profile, from the store it is in, and keeps its URLs and its store for the next login.

### The credential in the system keychain

`cs auth login --credential-store keychain` keeps the key and the token of the profile in the keychain of the system instead of `credentials.json`. The store is a setting of the profile: later logins keep it, and `--credential-store file` takes the profile back to the file. `file` is the default, so a profile that never asks for the keychain, and CI, which runs on variables, work as before.

```bash
cs auth login --profile prod --api-url https://sous.example.com --credential-store keychain
cs profile show prod       # credential_store: keychain, and the item of the keychain
cs auth logout --profile prod
```

| Platform | Keychain | Program | Item |
| --- | --- | --- | --- |
| macOS | the login keychain | `/usr/bin/security` | generic password of service `sous`, account the name of the profile |
| Linux | the Secret Service: GNOME Keyring, KWallet | `secret-tool` of libsecret (package `libsecret-tools` on Debian and Ubuntu) | attributes `service sous` and `account <profile>` |
| Windows, others | none | | |

The item holds the credential in JSON, as `credentials.json` would. A login that moves a profile to the keychain removes its credential from `credentials.json` once the keychain has kept it, and removes the file when no profile is left in it; a login that moves it back removes the item. Renewed tokens go to the keychain, and `cs auth logout` and `cs profile delete` remove the item. `cs auth whoami`, `cs doctor`, `cs profile list` and `cs profile show` say which store a profile uses.

When the keychain cannot keep the credential, because the system has none, the program is not installed, no Secret Service runs (a server without a desktop session), or the keychain stays locked, the login fails, stores nothing, and says to use `--credential-store file`. `cs` never falls back to the file on its own: a secret goes only where the user chose.

The credential never travels in the arguments of a process, which any user of the machine reads with `ps`:

- On Linux, `secret-tool store` reads it from standard input, and `secret-tool lookup` prints it on standard output.
- On macOS, `security add-generic-password` takes a password in `-w <password>`, an argument, or prompts for it on the terminal when `-w` ends the command; that prompt does not read standard input when there is a terminal, and keeps 128 bytes, too few for an access token. So `cs` runs `security -i`, which reads its commands from standard input, and writes the command there, with the credential in base64; `ps` shows `/usr/bin/security -i` alone. `security -i` cuts a line longer than about 4 KiB and runs the rest as another command, so `cs` refuses a credential whose line would be longer, about 3,000 bytes, and reads back every write, removing an item that does not hold what was written.

The keychain keeps the credential encrypted at rest and out of backups of the configuration directory. It does not hide it from programs that run as the same user while the keychain is unlocked: an item that `security` creates can be read by `security` again without a prompt, and an unlocked Secret Service collection answers any program of the session.

The single session file of earlier versions of `cs`, `code-sous/auth.json`, becomes the profile `default` the first time `cs` reads its profiles, and is then removed, so that the key is kept in one place. `cs` says so on standard error.

Each field of what a command targets comes from the first of: its flag, its variable, the profile, its default. The credential comes from the first of `CS_CREDENTIAL`, `CS_TOKEN` and the profile: a credential of the environment overrides the profile's for every command and is never written, so that `cs` runs on variables alone. Without a tenant from `CS_TENANT` or a profile, `cs` asks the control plane for the tenant of the token.

| Variable | Overrides |
| --- | --- |
| `CS_PROFILE` | the profile, when `--profile` is not given; else the one `cs profile use` chose, or `default` |
| `CS_API_URL` | the URL of the control plane |
| `CS_GATEWAY_URL` | the URL of the HTTP gateway, which is the control plane's when no one gives it |
| `CS_TENANT` | the tenant |
| `CS_NAMESPACE` | the namespace, when `--namespace` (`-n`) is not given; `default` when nothing gives it |
| `CS_CREDENTIAL` | the credential of every command: an API key, exchanged for tokens in memory. `cs auth login` stores it when `--credential-file` is not given |
| `CS_TOKEN` | the credential of every command when `CS_CREDENTIAL` is not set: an access token, used as it is. `cs auth login` stores it when neither flag nor `CS_CREDENTIAL` gives a credential |

## Logging in

`cs auth login` logs in with a [Tikti](Enabled-Services-Tikti-IAM) API key of the tenant, which a tenant administrator creates for the audience of this Sous (see [Tikti IAM](Enabled-Services-Tikti-IAM#api-keys-for-the-cli)). The key is never a flag value: it is read from the file of `--credential-file`, from `CS_CREDENTIAL`, or from standard input, where a terminal is asked for it without echo.

The login takes four steps, and stores the profile only when all of them succeed:

1. It asks the control plane where Tikti is, with `GET /v1/auth/provider`. `--tikti-url` replaces this step.
2. It exchanges the key for an access token at Tikti (OAuth 2.0 `client_credentials`), with the API key source of the SDK.
3. It asks the control plane how it reads that token, with `GET /v1/auth/whoami`. The tenant comes from the token; `--tenant` only checks it.
4. It stores the profile, with its credential in the store the profile uses: `credentials.json`, or the keychain of `--credential-store keychain`.

A token of an API key lasts ten minutes. Before a call, `cs` replaces a token with less than a minute left, and stores the new one for the next command; a call that Sous answers with `401` gets a new token once and is sent again. `cs` learns when the token expires from its exchange, the `expires_in` of Tikti's answer, and stores that as `token_expires_at`, so it need not read the token. The developer logs in once per key. The requests that carry the key follow no redirect, and `cs` warns when the key would travel over plain `http` to a host that is not this machine.

`--token`, or `CS_TOKEN`, logs in with an access token issued elsewhere, such as the one `make -s stack-token` prints. Such a profile is not renewed and ends when its token expires: at the `exp` claim of a token that is a JWT with one, or else when the control plane says it does at the login.

```bash
cs auth login --token "$(make -s stack-token)"
cs auth whoami
curl -H "Authorization: Bearer $(cs auth token)" http://localhost:8080/v1/auth/whoami
```

## Output

Every command takes `-o text`, the default, `-o table`, `-o json` or `-o yaml`. JSON and YAML print what the API answered, with its field names; text and tables show the columns that matter to people. Lists print every page: `cs fn list` follows the cursors of the API to the end. `cs logs -o json` prints one JSON object per line of the log, so that it can be followed with `jq`.

```bash
cs fn list -o table
cs fn get reconcile -o yaml
cs activation list --status error --since 1h -o json | jq -r '.[].activation_id'
```

Errors go to standard error, never to standard output. For people, an error is a few lines: what failed, the code and the request id of an error of the API, the fields at fault, the cause and the next step. With `-o json` it is one JSON object, in the shape of the error envelope of the API:

```json
{"error":{"message":"function reconcile not found","code":"CS_NOT_FOUND","status":404,"request_id":"req_7f3a","hint":"check the name and the namespace (--namespace); the list commands show what exists","exit_code":1}}
```

## Exit codes

The exit status says what kind of failure it was, so that a script can repeat what may work if repeated. It is decided in one place, package [`internal/cli/failure`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/failure/failure.go), by the code of an error of the API first and then by its status:

| Code | Meaning |
| --- | --- |
| `0` | Success. |
| `1` | Wrong usage, a profile or a local file that cannot be used, or the API refused the request: a `4xx` but `429`, such as `CS_NOT_FOUND`, `CS_AUTHZ_DENIED` or `CS_VALIDATION_FAILED`. |
| `2` | The API failed (`5xx`), had no room for the request (`429`, such as `CS_RATE_LIMITED` or `CS_CONCURRENCY_LIMIT`, after the SDK repeated it), or could not be reached: the same command may work if repeated. |
| `3` | The function ran and failed: an activation that ended in `error` or `timeout`, a `CS_RUNTIME_*` answer such as `504 CS_RUNTIME_TIMEOUT`, or `cs fn test` of a function that failed. |

`cs invoke` prints the outcome of a function that failed, then exits `3` with the activation in the error, so that `cs logs <activation>` reads why. `cs http` exits `0` whatever status the function answers with, since the function answered; with `--fail`, as `curl --fail`, an answer outside `2xx` exits `3` after it is printed.

## Running a function here: cs fn test

`cs fn test [<dir>]` runs the function of a directory on the runtime its manifest names, `cs-js`, `cs-python` or `cs-wasm`, with the same runner code as the invoker of the cluster, the manifest's limits, and its capability checks. It prints the outcome as `cs invoke` does, and the log of the run on standard error.

```bash
cs fn test reconcile --event fixtures/order.json
cs fn test reconcile --data '{"id":"o_1"}' --trigger schedule --env MODE=test -o json
```

- `--event <file>` (or `-` for standard input) and `--data <json>` give the event; without them it is `{}`.
- `--trigger` sets `ctx.trigger.type`, `api` by default, with the keys of `ctx.trigger.source` the platform sets for that trigger.
- `--env NAME=VALUE` gives the function its variables (`cs.env`).
- `--stack <file>` gives the function the services of a stack, and `--tenant` says whom it runs as there.

Without `--stack` the run is offline: it has none of the services of the platform, and the function runs as the tenant `local`. A call to `cs.kv`, `cs.codeq`, `cs.http` or the workflow API of Cadence (`cs.cadence.startWorkflow` and the calls beside it) fails with an error that says it is not available and how to get it, after the checks of the manifest, so that a capability the manifest lacks still fails as it would on the platform.

### On the services of a stack: --stack

```bash
make stack-up && make stack-config          # the local stack, and the configuration of its server
cs fn test reconcile --stack .stack/run/sous.yaml --tenant acme-dev --data '{"id":"o_1"}'
```

`--stack <file>` takes the configuration file of a Sous server, such as `.stack/run/sous.yaml`, which `make stack-config` writes for the [local stack](Operators-Deployment-Docker-Compose). The function still runs on this machine, in the process of `cs`, and its calls reach the services that file names:

- `cs.kv` reads and writes the keys of the tenant in the storage, the ones the deployed functions of the tenant see, so a key a run stores is there for the next run and for a deployed function.
- `cs.codeq.publish` publishes to the topics of the tenant on the queue, with the codeQ credential the installation keeps for the tenant. A subscription of the installation runs its function for the message. The platform's own topics are refused, as the invoker refuses them.
- `cs.http.fetch` makes real requests, under the manifest's `allowHosts`, the [egress policy](Operators-Security#egress-allowlists) of the tenant and the block of private addresses: the same three checks, by the same code, as on the platform. A function cannot reach `localhost` here either.
- The calls to Cadence, `cs.cadence.startWorkflow` and the calls beside it ([Workflow Clients](Programming-Model-Workflow-Clients)), start and talk to real workflows of the Cadence the file names (`cs_cadence_poller.cadence.addr`), on the domains it gives the tenant (`cs_cadence_poller.tenant_domains`). A file that names no Cadence fails them with `CS_CADENCE_UNAVAILABLE`.
- `cs.invoke` does not work, on a stack as offline: `cs fn test` runs one function. A function that calls others is tested with `cs fn deploy` and `cs invoke`. `cs.cadence.heartbeat` fails as offline too, since the run is no activity of Cadence.

The function runs as `--tenant`, which by default is `CS_TENANT` or the tenant of the profile in use, in the namespace of `--namespace`; without a tenant from any of them the command says to pass one. Its result, its error and its log are cut to the sizes the file sets (`cs_invoker_pool.limits`).

Before the function runs, `cs` asks the storage and the queue whether they are there, as the readiness of a server does. A file that is not the configuration of a server ends the command with `1`, and services that do not answer end it with `2`; neither runs the function. Every run exchanges the installation's keys for tokens at Tikti, which limits the exchanges of a key a minute; [Local Test](Development-Tools-Local-Test#on-the-services-of-a-stack) says how many.

The file holds the credentials of the installation, of its storage and of its queues, so `--stack` is for a stack of one's own, not for a tenant of somebody else's installation, who has an API key and tests with `cs fn deploy` and `cs invoke`. Its addresses must be reachable from this machine: those of `make stack-up` are, while the Compose stack does not publish its CefasDB and its codeQ to the host. What the run does to the keys and the topics of the tenant is real, and stays.

## Templates: cs fn init

`cs fn init <dir>` writes a new function into a directory: its manifest, the code of a template, and the declarations of what its runtime gives it, `cs.d.ts` for `--runtime js` and `cs.pyi`, the module `cs`, for `--runtime python`, for an editor. The packages `@osvaldoandrade/sous-function` on npm and `sous-function` on PyPI ship the same declarations, for a project that keeps them in one place. `--runtime wasm` writes a function in Rust: `Cargo.toml`, which depends on the crate [`sous-function`](Creating-Functions-WebAssembly#the-crate-sous-function) of the release of the CLI, `src/lib.rs`, and a README on building `module.wasm`, or building it from TinyGo, AssemblyScript, C or Zig instead. The name of the function is the name of the directory.

```bash
cs fn init reconcile
cs fn init greeter --runtime python
cs fn init nightly --template scheduled-job
cs fn init --list
```

The templates are in [`internal/cli/templates/files`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/templates/files), one directory per runtime and template:

| Template | Runtime | Trigger | KV prefix | codeQ topics | HTTP hosts |
| --- | --- | --- | --- | --- | --- |
| `http-handler` (default) | js | HTTP gateway or `cs invoke` | `ctr:` | `jobs.*` | `api.example.com` |
| `scheduled-job` | js | schedule | `job:` | `jobs.scheduled.*` | none |
| `cadence-activity` | js | Cadence activity | `act:` | `cadence.activity.*` | `api.example.com` |
| `codeq-consumer` | js | codeQ subscription | `idem:` | `consumer.*` | none |
| `http-handler` | python | HTTP gateway or `cs invoke` | none | none | none |
| `http-handler` | wasm | HTTP gateway or `cs invoke` | none | none | none |

`scheduled-job` and `codeq-consumer` use `cs.kv` and `cs.codeq`, so `cs fn test` runs them up to their first call to a service offline, and whole with `--stack`. A test in [`internal/cli/localrun`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/localrun) runs every template. To add one, write a directory under the runtime with a `manifest.json`, the entry file and a `README.md`, whose first line is the description `cs fn init --list` shows; `{{.Name}}` in its files becomes the name of the function.

## Publishing and signing

`cs fn deploy [<dir>]` reads the manifest of a directory, creates the function when it does not exist, uploads a draft of its files and publishes it. Its function is the one `--name` names, or else the `name` of the manifest, which `cs fn init` writes, or else the one named as the directory. `cs publish <function> [<dir>]` uploads and publishes a function that exists, and refuses a name that no function has, so that a typo makes no new function. Both are `Functions.Deploy` of the SDK. Both send `manifest.json`, the entry file of the runtime and the files the manifest's imports name by path, none of them outside the directory, and both take the configuration of the version:

- `--alias` to point an alias at the new version;
- `--invoke-http-roles`, `--invoke-schedule-roles` and `--invoke-cadence-roles`: who may run the version, by trigger. Without roles nobody may;
- `--timeout-ms`, `--memory-mb` and `--max-concurrency`, which default to the manifest's limits;
- `--env NAME=VALUE` and `--secret NAME=provider/path`;
- `--sign-key <file>`, which signs the publish.

The durability and the sampling policy of the version are the manifest's (`durability` and `sampling` in `manifest.json`), and so are its capabilities. `cs fn versions` and `cs fn get` show the sampling of a version, or of the latest one: `always` when it has none, `head 10/min`, `tail errors,slow>=250ms` or `probabilistic 0.05`.

An installation with `plugins.signing.required` refuses a publish without a signature ([Signing and SBOM](Managing-Functions-Signing-and-SBOM)). `cs signing-key rotate --out <file>` makes a key pair for the tenant and writes it to a new file readable by the user alone; the private key is in that answer only. `--sign-key <file>` then signs each publish with it, through the SDK (`client.Ed25519Signer`): the digest of the uploaded bundle, the function, and the configuration the version is stored with, which the SDK sends whole, the manifest's limits, capabilities, durability and sampling filled in. A function whose manifest declares imports cannot be signed before its publish, which freezes them into the bundle: such a signed publish is refused before anything is sent, with exit `1` and `the publish cannot be signed`.

```bash
cs signing-key rotate --out ~/.sous/acme.key
cs publish reconcile ./reconcile --alias prod --sign-key ~/.sous/acme.key --invoke-http-roles cs:function:invoke:api
cs fn versions reconcile
cs fn rollback reconcile --alias prod
```

## Triggers

```bash
cs schedule create reconcile-5m --function reconcile@prod --every 5m
cs schedule create nightly --function report@prod --cron '0 3 * * *' --tz Europe/Lisbon
cs schedule update nightly --function report@prod --cron '0 4 * * *' --tz Europe/Lisbon
cs subscription create orders --topic orders.created --function fulfil@prod --mode unordered --max-concurrency 8
cs subscription disable orders
cs worker create payments --domain payments --tasklist payments-activities --worker-id sous-1 \
  --activity ChargeCard=charge@prod --activity RefundCard=refund@prod
```

`cs schedule update`, like `cs subscription update` and `cs worker update`, replaces what it names with what its flags say: a flag left out takes its default, as on create.

`cs worker create` takes `--activity <type>=<function>@<alias|version>` once per activity or workflow type, `--kind workflow` for a task list of workflows, and the pollers, limits and codecs of the binding.

## Checking a setup: cs doctor

`cs doctor` checks, in order: that the profile is logged in; that the control plane is alive (`/healthz`) and says what it is (`/v1/info`); that it is ready (`/readyz`); that it accepts the session (`/v1/auth/whoami`); that Tikti renews the token of an API key; that `python3` is on the `PATH`; that the `cs-js` runtime runs a template; and that the configuration directory is writable. Each check passes, warns or fails; the command fails with the exit status of the first check that failed, `2` for a server that does not answer.

```bash
cs doctor
cs doctor -o json
```

## Tips for scripting

- Use `-o json` and `jq` rather than parsing text, and branch on the exit status: repeat on `2`, fix the request on `1`, read the log on `3`.
- In CI, run `cs` on variables alone: the URL of the control plane in `CS_API_URL` and the key in `CS_CREDENTIAL`, from the secrets of the job. `cs` exchanges the key in memory, learns the tenant from the token, and writes no file; the key never appears in argv. `CS_TOKEN` does the same with an access token issued elsewhere:

  ```bash
  export CS_API_URL=https://sous.example.com CS_CREDENTIAL="$SOUS_API_KEY"
  cs fn deploy ./reconcile --alias prod --invoke-http-roles cs:function:invoke:api
  ```
- Name the target of each command with `--profile`, or with `CS_API_URL`, `CS_TENANT` and `CS_NAMESPACE` over a profile, rather than logging in again.
- To call a route of the REST API yourself, take the token of the profile: `curl -H "Authorization: Bearer $(cs auth token)" ...`.

## See also

- [Reference: CLI](Reference-CLI): every command and flag.
- [Clients](Developers-Clients): the Go SDK that `cs` is built on, and the other SDKs.
- [REST API](Developers-REST-API): the requests the commands send.
- [Error Model](Reference-Error-Codes): the codes of the errors of the API, which decide the exit status.
- [Getting Started](Developers-Getting-Started) and [Local Dev to Publish](Tutorial-Local-Dev-to-Publish): the commands in a walk-through.
