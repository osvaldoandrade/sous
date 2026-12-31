# Developers: CLI

`cs` is the command line of Sous. Use it to write, test, publish and call functions, and to manage their triggers, from a terminal, a script or a CI job.

This page shows how to use it. [Reference: CLI](Reference-CLI) lists every command and flag, and `cs <command> --help` prints the same text.

## Install

| How | Command |
|---|---|
| npm | `npm install -g @osvaldoandrade/cs` |
| A binary | Download `cs-<os>-<arch>` from the [latest release](https://github.com/osvaldoandrade/sous/releases/latest) |
| From source, with Go and `git` | `curl -fsSL https://raw.githubusercontent.com/osvaldoandrade/sous/main/install.sh \| sh` |
| From a checkout of the repository | `make build`, which writes `bin/cs` |

`cs` runs on Linux, macOS and Windows, on amd64 and arm64. [Clients](Developers-Clients#install-the-cli-from-npm) covers the npm package in detail.

For shell completion, `cs completion bash` (or `zsh`, `fish`, `powershell`) prints the script. `cs completion bash --help` says where to put it.

## A first session

With the [local stack](Developers-Getting-Started) and its server running:

```bash
# Log in once. cs keeps the session and renews its token.
cs auth login --api-url http://localhost:8080 --credential-file .stack/run/sous-acme-dev.credential

# Write a function and run it on this machine.
cs fn init reconcile
cs fn test reconcile --data '{"id":"o_1"}'

# Create it, upload it, publish it, and point the alias prod at the new version.
cs fn deploy reconcile --alias prod --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http

# Run it, then read its log.
cs invoke reconcile@prod --data '{"id":"o_1"}'
cs logs <activation-id>
```

`cs invoke` prints the activation ID that `cs logs` needs. `reconcile@prod` is a reference to a function: `<function>@<alias>` or `<function>@<version>`, such as `reconcile@17`.

## The commands

| Command | What it does | SDK service |
| --- | --- | --- |
| `cs auth login`, `whoami`, `token`, `logout` | Log in, show the session, print a token, log out | `Auth` |
| `cs profile list`, `show`, `use`, `delete` | Manage the profiles | none: local |
| `cs fn init`, `cs fn test` | Write a new function from a template; run it on this machine | none: local |
| `cs fn create`, `get`, `list`, `delete` | Manage the functions of the namespace | `Functions` |
| `cs fn deploy` | Create the function if needed, upload it and publish it | `Functions.Deploy` |
| `cs publish` | Upload and publish a function that exists | `Functions.Get`, `Functions.Deploy` |
| `cs fn versions`, `cs fn sbom`, `cs fn rollback` | Read versions, print an SBOM, point an alias back | `Versions`, `Aliases` |
| `cs alias set`, `get`, `list`, `delete` | Point aliases at versions | `Aliases` |
| `cs invoke` | Call a function, and wait or not (`--async`, `--wait`) | `Invocations` |
| `cs http` | Send an HTTP request to a function through the gateway | `Invocations.HTTP` |
| `cs activation get`, `list`, `tree` | Read the runs of functions | `Activations` |
| `cs logs` | Print the log of a run, or follow it with `--follow` | `Logs` |
| `cs schedule`, `cs subscription`, `cs worker` | Run functions on schedules, codeQ topics and Cadence task lists | `Schedules`, `Subscriptions`, `Workers` |
| `cs egress`, `cs audit`, `cs signing-key` | The tenant's egress policy, audit history and signing keys | `Egress`, `Audit`, `SigningKeys` |
| `cs namespace list`, `cs info` | The tenant's namespaces; the server's version and limits | `Namespaces`, `Info` |
| `cs doctor` | Check your setup | `Health`, `Info`, `Auth` |
| `cs completion`, `cs version` | Shell completion; the version of `cs` | none |

`cs cadence worker` is another name of `cs worker`, and `cs codeq subscription` of `cs subscription`.

Every command except the local ones calls the [REST API](Developers-REST-API) through the [Go SDK](Developers-Clients#go), so a program can do what `cs` does. The last column names the SDK service.

## Logging in

You log in with an API key: a credential of your tenant that an administrator creates in Tikti for this Sous installation. See [API keys for the CLI](Enabled-Services-Tikti-IAM#api-keys-for-the-cli).

```bash
cs auth login --api-url https://sous.example.com --credential-file ~/keys/acme-prod
cs auth whoami
```

`cs` reads the key from the first of these:

1. the file of `--credential-file`;
2. the variable `CS_CREDENTIAL`;
3. standard input. On a terminal, `cs` asks for the key and does not show it.

There is no flag that takes the key itself, so it never appears in your shell history or in the process list.

What the login does:

1. It asks the control plane where Tikti is (`GET /v1/auth/provider`). `--tikti-url` replaces this step.
2. It exchanges the key for an access token at Tikti.
3. It asks the control plane whether it accepts the token (`GET /v1/auth/whoami`). The tenant comes from the token. `--tenant` only checks that it is the one you expect.
4. It saves the profile and the credential. If any step fails, it saves nothing.

**You log in once per key.** A token lasts ten minutes. `cs` replaces it when less than a minute is left, and once more if Sous answers `401`.

`cs` warns you when it would send the key over plain `http` to another machine. Requests that carry the key follow no redirect.

### Log in with a token

If you have an access token and no key, pass it with `--token` or `CS_TOKEN`:

```bash
cs auth login --token "$(make -s stack-token)"
```

`cs` cannot renew such a session. It ends when the token expires.

### Use your session in other tools

`cs auth token` prints a token that is still valid:

```bash
curl -H "Authorization: Bearer $(cs auth token)" http://localhost:8080/v1/auth/whoami
```

## Profiles

A **profile** holds the URLs, the tenant, the namespace and the credential of one login. Keep one for each installation or tenant:

```bash
cs auth login --profile prod --api-url https://sous.example.com --credential-file ~/keys/acme-prod
cs fn list --profile prod
CS_PROFILE=prod cs invoke reconcile@prod
cs profile use prod        # prod from now on, without --profile
cs profile list            # the profile in use is marked *
cs profile show            # its URLs, and where its credential is; never the credential
cs profile delete staging  # the profile and its credential
```

A command uses the first of: `--profile`, `CS_PROFILE`, the profile chosen with `cs profile use`, and `default`.

### Where profiles are stored

| Platform | Directory |
| --- | --- |
| Linux | `$XDG_CONFIG_HOME/sous`, or `$HOME/.config/sous` |
| macOS | `$HOME/Library/Application Support/sous` |
| Windows | `%AppData%\sous` |

| File | Holds, for each profile |
|---|---|
| `config.json` | `api_url`, `gateway_url`, `tenant`, `namespace`, `token_url`, and `credential_store` for a profile that uses the keychain. Also the profile in use, `current_profile`. No secret |
| `credentials.json` | `api_key`, `token` and `token_expires_at` |

Only you can read the directory (mode `0700`) and the files (`0600`). The key in `credentials.json` is in clear text; to keep it out of files, use the [keychain](#the-credential-in-the-system-keychain).

`cs auth logout` removes the credential and keeps the rest of the profile for the next login.

If `cs` finds a session file of an older release, `code-sous/auth.json`, it turns it into the profile `default` and removes the file.

### Environment variables

Each setting comes from the first of: its flag, its variable, the profile, the default. Variables alone are enough to run `cs`, without a profile.

| Variable | Sets |
| --- | --- |
| `CS_PROFILE` | The profile, when you do not pass `--profile` |
| `CS_API_URL` | The URL of the control plane |
| `CS_GATEWAY_URL` | The URL of the HTTP gateway. Default: the control plane's URL |
| `CS_TENANT` | The tenant. Without it and without a profile, `cs` asks the control plane for the token's tenant |
| `CS_NAMESPACE` | The namespace, when you do not pass `--namespace` (`-n`). Default: `default` |
| `CS_CREDENTIAL` | An API key. `cs` exchanges it for tokens in memory |
| `CS_TOKEN` | An access token, used as it is. Ignored when `CS_CREDENTIAL` is set |

`CS_CREDENTIAL` and `CS_TOKEN` override the profile's credential for every command. `cs` never writes them to disk, except in `cs auth login`, which saves the credential you log in with.

### The credential in the system keychain

To keep the key and the token out of files, store them in the keychain of your system:

```bash
cs auth login --profile prod --api-url https://sous.example.com --credential-store keychain
cs profile show prod       # credential_store: keychain, and the name of the item
```

The profile remembers its store: later logins and renewed tokens go to the keychain too. `--credential-store file` moves the profile back to `credentials.json`. A login that moves a credential removes it from the store it leaves. The default is `file`.

| Platform | Keychain | Program `cs` uses | Item |
| --- | --- | --- | --- |
| macOS | The login keychain | `/usr/bin/security` | Generic password, service `sous`, account: the profile's name |
| Linux | The Secret Service: GNOME Keyring, KWallet | `secret-tool` of libsecret (package `libsecret-tools` on Debian and Ubuntu) | Attributes `service sous` and `account <profile>` |
| Windows, others | Not supported | | |

`cs auth whoami`, `cs doctor`, `cs profile list` and `cs profile show` say which store a profile uses. `cs auth logout` and `cs profile delete` remove the item.

Limits and caveats:

- **If the keychain cannot be used**, the login fails, saves nothing and suggests `--credential-store file`. This happens when the system has no keychain, the program is not installed, the keychain stays locked, or no Secret Service runs, as on a server without a desktop. `cs` never falls back to the file by itself.
- **On macOS a credential can have about 3,000 bytes**, and on Linux 8,192. `cs` refuses a longer one.
- **On macOS a profile that uses the keychain** needs a name of letters, digits and `.`, `_`, `@`, `+`, `-`, starting with a letter or a digit.
- **The keychain protects the credential at rest** and in backups. It does not hide it from other programs that run as you while it is unlocked.
- **The credential is never in the arguments of a process**, where other users of the machine could read it with `ps`. `cs` passes it to the keychain program on standard input.

## Running a function here: cs fn test

`cs fn test [<dir>]` runs a function on your machine, with the same runtime code as the server, its manifest's timeout and its capability checks. No server is involved.

```bash
cs fn test reconcile --event fixtures/order.json
cs fn test reconcile --data '{"id":"o_1"}' --trigger schedule --env MODE=test -o json
```

It prints the outcome as `cs invoke` does, and the function's log on standard error. A `cs-python` function needs a `python3` on your `PATH`.

| Flag | Meaning |
|---|---|
| `--event <file>`, `--data <json>` | The event. `--event -` reads standard input. Default: `{}` |
| `--trigger <type>` | What the function sees in `ctx.trigger`: `api` (default), `http`, `schedule`, `subscription`, `cadence` or `invoke`. The keys of `ctx.trigger.source` are the ones the platform sets |
| `--env NAME=VALUE` | A variable, read with `cs.env`. Repeat it for more |
| `--stack <file>` | Run with the services of a stack, as below |
| `--tenant <tenant>` | The tenant to run as, with `--stack` |

Without `--stack` the function runs offline, as the tenant `local`. A call to `cs.kv`, `cs.codeq`, `cs.http` or the Cadence workflow API (`cs.cadence.startWorkflow` and related calls) fails with an error that says how to get the service. Sous checks the manifest first, so a missing capability fails here as it does on the server.

### On the services of a stack: --stack

With `--stack`, the function still runs on your machine, but its calls reach real services:

```bash
make stack-up && make stack-config          # the local stack, and its configuration file
cs fn test reconcile --stack .stack/run/sous.yaml --tenant acme-dev --data '{"id":"o_1"}'
```

The file is the configuration of a Sous server. For the [local stack](Operators-Deployment-Docker-Compose), `make stack-config` writes it.

> **Warning:** What the function does to the tenant's keys and topics is real, and stays after the run.

| Call | What happens with `--stack` |
|---|---|
| `cs.kv` | Reads and writes the tenant's keys, the same ones its deployed functions use |
| `cs.codeq.publish` | Publishes to the tenant's topics. A subscription runs its function for the message. The platform's own topics are refused |
| `cs.http.fetch` | Makes real requests, limited by the manifest's `allowHosts`, the tenant's [egress policy](Operators-Security#egress-allowlists) and the block on private addresses. `localhost` is blocked too |
| `cs.cadence.startWorkflow` and the other [workflow client](Programming-Model-Workflow-Clients) calls | Reach the Cadence at `cs_cadence_poller.cadence.addr`, on the domains of the tenant in `cs_cadence_poller.tenant_domains`. Without that address they fail with `CS_CADENCE_UNAVAILABLE` |
| `cs.invoke` | Fails, as it does offline: `cs fn test` runs one function. Use `cs fn deploy` and `cs invoke` to test a function that calls others |
| `cs.cadence.heartbeat` | Fails, as it does offline: the run is not a Cadence activity |

Things to know:

- **Tenant and namespace.** The tenant comes from `--tenant`, `CS_TENANT` or your profile, and the namespace from `--namespace`, `CS_NAMESPACE` or your profile. Without a tenant the command stops.
- **Sizes.** The result, the error and the log are cut to the limits in the file (`cs_invoker_pool.limits`).
- **Checks before the run.** `cs` first asks the storage and the queue whether they answer. It exits `1` when the file is not a server configuration, and `2` when a service does not answer. In both cases the function does not run.
- **Many runs in a loop.** Each run exchanges the installation's keys for tokens, and Tikti limits exchanges per minute. See [Local Test](Development-Tools-Local-Test#on-the-services-of-a-stack).
- **Only for a stack of your own.** The file holds the credentials of the whole installation. On an installation that you use with an API key, test with `cs fn deploy` and `cs invoke`.
- **The addresses must be reachable from your machine.** Those of `make stack-up` are. The Compose stack does not publish its CefasDB and codeQ to the host.

## Templates: cs fn init

`cs fn init <dir>` writes a new function. The function's name is the name of the directory.

```bash
cs fn init reconcile
cs fn init greeter --runtime python
cs fn init nightly --template scheduled-job
cs fn init --list
```

| Template | Runtime | Trigger | KV prefix | codeQ topics | HTTP hosts |
| --- | --- | --- | --- | --- | --- |
| `http-handler` (default) | `js` | HTTP gateway or `cs invoke` | `ctr:` | `jobs.*` | `api.example.com` |
| `scheduled-job` | `js` | Schedule | `job:` | `jobs.scheduled.*` | none |
| `cadence-activity` | `js` | Cadence activity | `act:` | `cadence.activity.*` | `api.example.com` |
| `codeq-consumer` | `js` | codeQ subscription | `idem:` | `consumer.*` | none |
| `http-handler` | `python` | HTTP gateway or `cs invoke` | none | none | none |
| `http-handler` | `wasm` | HTTP gateway or `cs invoke` | none | none | none |

The last three columns are the capabilities in the template's manifest. `scheduled-job` and `codeq-consumer` use `cs.kv` and `cs.codeq`: offline, `cs fn test` stops at their first call to a service. Run them with `--stack`.

Each runtime gets what its language needs:

- **`js` and `python`:** type declarations for your editor, `cs.d.ts` or `cs.pyi`. The npm package `@osvaldoandrade/sous-function` carries the same declarations as `cs.d.ts`.
- **`wasm`:** a Rust crate, `Cargo.toml` and `src/lib.rs`, that depends on [`sous-function`](Creating-Functions-WebAssembly#the-crate-sous-function). Its README says how to build `module.wasm`, also from TinyGo, AssemblyScript, C or Zig. Build it before you run `cs fn test`.

To add a template to Sous, create a directory under its runtime in [`internal/cli/templates/files`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/templates/files) with a `manifest.json`, the entry file and a `README.md`. `cs fn init --list` shows the first line of the README. `{{.Name}}` in the files becomes the function's name.

## Publishing and signing

Two commands publish a directory as the next version:

| Command | Use it when | If the function does not exist |
|---|---|---|
| `cs fn deploy [<dir>]` | You want one command for everything | Creates it |
| `cs publish <function> [<dir>]` | The function exists and a mistyped name must fail | Fails |

`cs fn deploy` takes the function's name from `--name`, or else from `name` in the manifest, or else from the directory.

Both upload `manifest.json`, the runtime's entry file and the files that the manifest's imports name by path. A file outside the directory is refused. Both accept these flags:

| Flag | Meaning |
|---|---|
| `--alias` | Point this alias at the new version. It also requires the action `cs:function:alias:set` |
| `--invoke-http-roles`, `--invoke-schedule-roles`, `--invoke-cadence-roles` | Who may call the version through each kind of trigger. Without roles, nobody can |
| `--timeout-ms`, `--memory-mb`, `--max-concurrency` | Limits. Default: the manifest's |
| `--env NAME=VALUE` | A variable. Repeat it for more |
| `--secret NAME=provider/path` | A secret. Also `NAME` alone, or `NAME=provider/path#json-field:<key>`. Repeat it for more |
| `--sign-key <file>` | Sign the publish with this key |

Capabilities, `durability` and `sampling` have no flags: they come from the manifest. `cs fn versions` and `cs fn get` show a version's sampling as `always`, `head 10/min`, `tail errors,slow>=250ms` or `probabilistic 0.05`.

To go back to an earlier version, `cs fn rollback` points the alias at the version before the current one, or at the one you name with `--to`:

```bash
cs fn versions reconcile
cs fn rollback reconcile --alias prod
```

### Sign a publish

An installation with `plugins.signing.required` refuses a publish without a signature. Create a key once, then sign with it:

```bash
cs signing-key rotate --out ~/.sous/acme.key
cs publish reconcile ./reconcile --alias prod --sign-key ~/.sous/acme.key --invoke-http-roles cs:function:invoke:api
```

- `cs signing-key rotate` creates a key pair for the tenant. `--out` writes it to a new file that only you can read. The server returns the private key only this once.
- The signature covers the bundle, the function and the version's whole configuration.
- You cannot sign a function whose manifest declares imports, because the publish adds them to the bundle. The command sends nothing, prints `the publish cannot be signed` and exits `1`.

See [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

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

- **`update` replaces the whole trigger.** This holds for `cs schedule`, `cs subscription` and `cs worker`. A flag you leave out goes back to its default, not to its current value.
- **`cs worker create`** needs one `--activity <type>=<function>@<alias|version>` for each activity or workflow type. Pass `--kind workflow` for a task list of workflows. Other flags set the pollers, the limits and the codecs.
- The version must allow the trigger: publish it with `--invoke-schedule-roles` or `--invoke-cadence-roles`.

[Schedule](Event-Sources-Schedule), [codeQ Topics](Event-Sources-codeQ-Topics) and [Cadence Activities](Event-Sources-Cadence-Activities) explain each trigger.

## Output

Every command accepts `-o text` (the default), `-o table`, `-o json` or `-o yaml`. JSON and YAML print the API's answer with its field names. Text and tables show the main columns.

```bash
cs fn list -o table
cs fn get reconcile -o yaml
cs activation list --status error --since 1h -o json | jq -r '.[].activation_id'
```

- Lists print every page.
- `cs logs -o json` prints one JSON object per line of the log, so that `jq` can follow it.
- Errors go to standard error only. In text, an error shows what failed, its code and request ID, the fields at fault, the cause and the next step. With `-o json` it is one object:

```json
{"error":{"message":"function reconcile not found","code":"CS_NOT_FOUND","status":404,"request_id":"req_7f3a","hint":"check the name and the namespace (--namespace); the list commands show what exists","exit_code":1}}
```

## Exit codes

| Code | Meaning | What to do |
| --- | --- | --- |
| `0` | Success | |
| `1` | Wrong usage; a profile or a local file that cannot be used; or the API refused the request with a `4xx` other than `429`, such as `CS_NOT_FOUND`, `CS_AUTHZ_DENIED` or `CS_VALIDATION_FAILED` | Fix the command or the request |
| `2` | The API failed (`5xx`), had no room (`429`, such as `CS_RATE_LIMITED` or `CS_CONCURRENCY_LIMIT`, after the SDK's own retries), or could not be reached | Run the same command again |
| `3` | The function ran and failed: its activation ended in `error` or `timeout`, or the API returned `CS_RUNTIME_TIMEOUT`, `CS_RUNTIME_EXCEPTION`, `CS_RUNTIME_MEMORY_LIMIT` or `CS_RUNTIME_CAPABILITY_DENIED` | Read the log |

- `cs invoke` prints the outcome of a failed function before it exits `3`. The error names the activation, for `cs logs <activation>`.
- `cs http` exits `0` whatever status the function returns. With `--fail`, a status outside `2xx` exits `3`, after the answer is printed.

## Use cs in scripts and CI

In CI, log in with variables instead of `cs auth login`:

```bash
export CS_API_URL=https://sous.example.com CS_CREDENTIAL="$SOUS_API_KEY"
cs fn deploy ./reconcile --alias prod --invoke-http-roles cs:function:invoke:api
```

`cs` keeps the token in memory, learns the tenant from it, and writes no file. If your CI has an access token instead of a key, set `CS_TOKEN`.

- Parse `-o json` with `jq`, not the text output.
- Branch on the [exit code](#exit-codes).
- Choose the target of each command with `--profile` or the variables, not by logging in again.

## Checking a setup: cs doctor

When something does not work, run `cs doctor` first. `cs doctor -o json` prints the same for a script.

| Check | Passes when |
|---|---|
| `profile` | The profile, or the environment, has a control plane and a credential. If this fails, the next four checks do not run |
| `control-plane` | The control plane answers `/healthz` and `/v1/info` |
| `ready` | `/readyz` says that it reaches its services |
| `session` | The control plane accepts your token |
| `tikti` | Tikti renews your token. A login with a token gives a warning, since nothing renews it |
| `python3` | `python3` is on your `PATH`. Its absence is a warning |
| `runtime` | The `cs-js` runtime runs a template on this machine |
| `config-dir` | The configuration directory is writable |

Each check passes, warns or fails. The command exits with the code of the first check that failed, for example `2` for a server that does not answer.

## Next steps

- [Reference: CLI](Reference-CLI): every command and flag.
- [Local Dev to Publish](Tutorial-Local-Dev-to-Publish): the commands in a full scenario.
- [Clients](Developers-Clients): do the same from a program.
- [Error Codes](Reference-Error-Codes): every `CS_*` code.
