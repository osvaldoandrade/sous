# Reference: CLI

<!-- Generated from the commands of cs: go test ./internal/cli -run TestTheReferenceIsCurrent -update. Do not edit. -->

This page lists every command of `cs`, the command line of Sous, as `cs <command> --help` prints it. [CLI](Developers-CLI) tells how to use them. Each command is a call, or a few, of the Go SDK (package `client`), and the page names the operations of the [REST API](Developers-REST-API) each one sends.

## Profiles

`cs auth login` stores a profile, `default` unless `--profile`, `$CS_PROFILE` or `cs profile use` names another, in the directory `sous` of the user's configuration directory (`os.UserConfigDir`). `config.json` keeps where the profile sends its requests: `api_url`, `gateway_url`, `tenant`, `namespace` and `token_url`, and `credential_store` when it is `keychain`. `credentials.json`, readable by the user alone, keeps how it proves who it is: `api_key`, `token` and `token_expires_at`. A profile logged in with `--credential-store keychain` keeps them in the keychain of the system instead, the macOS keychain or the Secret Service of Linux, as the item of service `sous` whose account is the name of the profile. Both files are replaced in one step. The session of earlier versions of `cs`, `code-sous/auth.json`, becomes the profile `default` the first time.

Each field of a command's target comes from the first of: its flag, its variable, the profile, its default. The credential comes from `$CS_CREDENTIAL`, then `$CS_TOKEN`, then the profile: a credential of the environment overrides the profile's and is never stored, so that `cs` runs on variables alone, with no file. Without a tenant, `cs` asks the control plane for the tenant of the token.

| Variable | Overrides |
| --- | --- |
| `CS_PROFILE` | the profile, when `--profile` is not given; else the one of `cs profile use`, or `default` |
| `CS_API_URL` | the URL of the control plane |
| `CS_GATEWAY_URL` | the URL of the HTTP gateway |
| `CS_TENANT` | the tenant |
| `CS_NAMESPACE` | the namespace, when `--namespace` is not given |
| `CS_CREDENTIAL` | the credential: an API key, exchanged for tokens in memory; `cs auth login` stores it when no flag gives one |
| `CS_TOKEN` | the credential, when `$CS_CREDENTIAL` is not set: an access token, used as it is; `cs auth login` stores it when no flag and no `$CS_CREDENTIAL` give a credential |

## Output

Every command prints in the format of `-o`: `text` for people, `table`, `json` or `yaml`. JSON and YAML have the fields of the API. Errors go to standard error; with `-o json` an error is one JSON object, `{"error":{"message","code","status","request_id","activation_id","details","cause","hint","exit_code"}}`.

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | success |
| `1` | wrong usage, a configuration or a local file that cannot be used, or the API refused the request (4xx but 429) |
| `2` | the API failed (5xx), was busy (429) or could not be reached: the same command may work if repeated |
| `3` | the function ran and failed |

## Global flags

Every command takes these flags.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-n`, `--namespace <string>` |  | Namespace of the command (default: $CS_NAMESPACE, the profile's, or default). |
| `-o`, `--output <string>` | `text` | Output format: text, json, yaml or table. |
| `--profile <string>` |  | Profile to use (default: $CS_PROFILE, the one of cs profile use, or default). |

## cs activation

Read the runs of functions.

| Command | Does |
| --- | --- |
| [`cs activation get`](#cs-activation-get) | Show an activation: a run of a function, with its outcome. |
| [`cs activation list`](#cs-activation-list) | List the finished activations of the namespace, newest first. |
| [`cs activation tree`](#cs-activation-tree) | Show the activations that the code of an activation triggered, as a tree. |

## cs activation get

Show an activation: a run of a function, with its outcome.

```text
cs activation get <activation>
```

Calls `getActivation`.

## cs activation list

List the finished activations of the namespace, newest first.

```text
cs activation list [flags]
```

Examples:

```bash
cs activation list --function hello --status error --since 1h
cs activation list --all-namespaces --limit 20
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `-A`, `--all-namespaces` |  | The activations of every namespace. |
| `--function <string>` |  | Only the activations of this function. |
| `--limit <int>` |  | Print no more than this many activations (default: all). |
| `--since <time>` |  | Only the activations that started from then: a time, or a duration before now such as 1h. |
| `--status <string>` |  | Only the activations with this status: success, error or timeout. |
| `--until <time>` |  | Only the activations that started before then: a time, or a duration before now. |

Calls `listActivations`.

## cs activation tree

Show the activations that the code of an activation triggered, as a tree.

```text
cs activation tree <activation>
```

Calls `getActivationTree`.

## cs alias

Point the aliases of a function at its versions.

| Command | Does |
| --- | --- |
| [`cs alias delete`](#cs-alias-delete) | Delete an alias. |
| [`cs alias get`](#cs-alias-get) | Show the version an alias points at. |
| [`cs alias list`](#cs-alias-list) | List the aliases of a function. |
| [`cs alias set`](#cs-alias-set) | Point an alias at a version. |

## cs alias delete

Delete an alias.

```text
cs alias delete <function> <alias>
```

Calls `deleteAlias`.

## cs alias get

Show the version an alias points at.

```text
cs alias get <function> <alias>
```

Calls `getAlias`.

## cs alias list

List the aliases of a function.

```text
cs alias list <function>
```

Calls `listAliases`.

## cs alias set

Point an alias at a version.

```text
cs alias set <function> <alias> <version>
```

Examples:

```bash
cs alias set hello prod 3
```

Calls `setAlias`.

## cs audit

Read the audit history of the tenant.

| Command | Does |
| --- | --- |
| [`cs audit list`](#cs-audit-list) | List the changes made to the tenant, newest first. |

## cs audit list

List the changes made to the tenant, newest first.

```text
cs audit list [flags]
```

Examples:

```bash
cs audit list --since 24h --action function.publish
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--action <string>` |  | Only the changes of this action, such as function.publish. |
| `--actor <string>` |  | Only the changes of this principal (sub). |
| `--limit <int>` |  | Print no more than this many changes (default: all). |
| `--since <time>` |  | Only the changes from then: a time, or a duration before now such as 24h. |

Calls `getAuditHistory`.

## cs auth

Log in, and show who the session is.

| Command | Does |
| --- | --- |
| [`cs auth login`](#cs-auth-login) | Log in with a Tikti API key of the tenant, and keep the session alive. |
| [`cs auth logout`](#cs-auth-logout) | Remove the credential of the profile; its URLs stay for the next login. |
| [`cs auth token`](#cs-auth-token) | Print an access token that is still valid, for other tools. |
| [`cs auth whoami`](#cs-auth-whoami) | Show who the session is, for which tenant and with which roles. |

## cs auth login

Log in with a Tikti API key of the tenant, and keep the session alive.

```text
cs auth login [flags]
```

Log in with a Tikti API key of the tenant, and keep the session alive.

The key is read from --credential-file, from $CS_CREDENTIAL, or from standard input, where a terminal is asked for it without echo. cs exchanges it for an access token at the Tikti the control plane names, asks the control plane whether it accepts the token, and only then stores the profile: its URLs, tenant and namespace in config.json, the key and the token in credentials.json, readable by the user alone. The token is renewed with the key before it expires.

With --credential-store keychain, the key and the token go to the keychain of the system instead: the macOS keychain, through /usr/bin/security, or the Secret Service of Linux, through secret-tool. When that keychain cannot keep them, the login fails and stores nothing. The profile keeps its store for the next logins; a login that moves it removes the credential from the store it leaves.

With --token, or $CS_TOKEN, cs logs in with an access token issued elsewhere, which ends when the token expires.

Examples:

```bash
cs auth login --api-url http://localhost:8080 --credential-file key.txt
cs auth login --profile prod --api-url https://sous.example.com --credential-store keychain
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--api-url <string>` |  | Control plane URL (default: the profile's, or http://localhost:8080). |
| `--credential-file <string>` |  | File with the Tikti API key (default: $CS_CREDENTIAL, or standard input). |
| `--credential-store <string>` |  | Where to keep the credential: file for credentials.json, keychain for the keychain of the system (default: the profile's, or file). |
| `--gateway-url <string>` |  | HTTP gateway URL (default: the control plane's). |
| `--tenant <string>` |  | Tenant the login must be for (default: the tenant of the key). |
| `--tikti-url <string>` |  | Tikti URL (default: the one the control plane names). |
| `--token <string>` |  | Log in with an access token issued elsewhere, instead of an API key. |

Calls `getLoginInfo`, `getWhoami`.

## cs auth logout

Remove the credential of the profile; its URLs stay for the next login.

```text
cs auth logout
```

Remove the credential of the profile, from credentials.json or from the keychain of the system, where the profile keeps it. Its URLs and its store stay for the next login.

## cs auth token

Print an access token that is still valid, for other tools.

```text
cs auth token
```

Examples:

```bash
curl -H "Authorization: Bearer $(cs auth token)" http://localhost:8080/v1/auth/whoami
```

## cs auth whoami

Show who the session is, for which tenant and with which roles.

```text
cs auth whoami
```

Calls `getWhoami`.

## cs completion

Generate the autocompletion script for the specified shell.

| Command | Does |
| --- | --- |
| [`cs completion bash`](#cs-completion-bash) | Generate the autocompletion script for bash. |
| [`cs completion fish`](#cs-completion-fish) | Generate the autocompletion script for fish. |
| [`cs completion powershell`](#cs-completion-powershell) | Generate the autocompletion script for powershell. |
| [`cs completion zsh`](#cs-completion-zsh) | Generate the autocompletion script for zsh. |

## cs completion bash

Generate the autocompletion script for bash.

```text
cs completion bash
```

Generate the autocompletion script for the bash shell.

This script depends on the 'bash-completion' package. If it is not installed already, you can install it via your OS's package manager.

To load completions in your current shell session:

source <(cs completion bash)

To load completions for every new session, execute once:

#### Linux:

cs completion bash > /etc/bash_completion.d/cs

#### macOS:

cs completion bash > $(brew --prefix)/etc/bash_completion.d/cs

You will need to start a new shell for this setup to take effect.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--no-descriptions` |  | disable completion descriptions. |

## cs completion fish

Generate the autocompletion script for fish.

```text
cs completion fish [flags]
```

Generate the autocompletion script for the fish shell.

To load completions in your current shell session:

cs completion fish | source

To load completions for every new session, execute once:

cs completion fish > ~/.config/fish/completions/cs.fish

You will need to start a new shell for this setup to take effect.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--no-descriptions` |  | disable completion descriptions. |

## cs completion powershell

Generate the autocompletion script for powershell.

```text
cs completion powershell [flags]
```

Generate the autocompletion script for powershell.

To load completions in your current shell session:

cs completion powershell | Out-String | Invoke-Expression

To load completions for every new session, add the output of the above command to your powershell profile.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--no-descriptions` |  | disable completion descriptions. |

## cs completion zsh

Generate the autocompletion script for zsh.

```text
cs completion zsh [flags]
```

Generate the autocompletion script for the zsh shell.

If shell completion is not already enabled in your environment you will need to enable it. You can execute the following once:

echo "autoload -U compinit; compinit" >> ~/.zshrc

To load completions in your current shell session:

source <(cs completion zsh)

To load completions for every new session, execute once:

#### Linux:

cs completion zsh > "${fpath[1]}/_cs"

#### macOS:

cs completion zsh > $(brew --prefix)/share/zsh/site-functions/_cs

You will need to start a new shell for this setup to take effect.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--no-descriptions` |  | disable completion descriptions. |

## cs doctor

Check the profile, the server, Tikti and what cs fn test needs.

```text
cs doctor
```

Check what cs needs: a profile that is logged in, a control plane that is alive and ready and accepts the session, the Tikti that renews it, a python3 for cs-python functions, and the local runtime of cs fn test. Each check passes, warns or fails; the command fails when one fails, with the exit status of the first that did.

Calls `getHealth`, `getReadiness`, `getInfo`, `getLoginInfo`, `getWhoami`.

## cs egress

Read and replace where the functions of the tenant may connect.

| Command | Does |
| --- | --- |
| [`cs egress get`](#cs-egress-get) | Show the egress policy that applies to the functions of the tenant. |
| [`cs egress set`](#cs-egress-set) | Replace the egress policy of the tenant. |

## cs egress get

Show the egress policy that applies to the functions of the tenant.

```text
cs egress get
```

Calls `getEgressPolicy`.

## cs egress set

Replace the egress policy of the tenant.

```text
cs egress set [flags]
```

Replace the egress policy of the tenant: the hosts and addresses its functions may reach with cs.http, besides what their manifests allow. The block of private addresses applies whatever the policy says. --file takes a policy in JSON, such as cs egress get -o json prints.

Examples:

```bash
cs egress set --allow-host api.example.com --allow-host '*.stripe.com' --default-deny
cs egress set --file policy.json
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--allow-cidr <stringArray>` |  | Address or CIDR range that functions may reach; repeat for more. |
| `--allow-host <stringArray>` |  | Host, or *.domain, that functions may reach; repeat for more. |
| `--default-deny` |  | Refuse what nothing allows. |
| `--deny-host <stringArray>` |  | Host that functions may not reach, checked first; repeat for more. |
| `--file <string>` |  | File with the policy, in JSON; - reads standard input. |

Calls `putEgressPolicy`.

## cs fn

Write, test, deploy and manage functions.

| Command | Does |
| --- | --- |
| [`cs fn create`](#cs-fn-create) | Create a function. |
| [`cs fn delete`](#cs-fn-delete) | Delete a function, its versions, aliases and triggers. |
| [`cs fn deploy`](#cs-fn-deploy) | Create the function of a directory if needed, upload its code and publish it. |
| [`cs fn get`](#cs-fn-get) | Show a function, its aliases and its latest version. |
| [`cs fn init`](#cs-fn-init) | Write a new function from a template. |
| [`cs fn list`](#cs-fn-list) | List the functions of the namespace. |
| [`cs fn rollback`](#cs-fn-rollback) | Point an alias back at the version before the one it points at. |
| [`cs fn sbom`](#cs-fn-sbom) | Print the CycloneDX SBOM of a version. |
| [`cs fn test`](#cs-fn-test) | Run the function of a directory on this machine. |
| [`cs fn versions`](#cs-fn-versions) | List the versions of a function, or show one. |

## cs fn create

Create a function.

```text
cs fn create <name> [flags]
```

Create a function in the namespace. Creating a function that exists with the same runtime answers with it; with another runtime it fails with CS_ALREADY_EXISTS.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--runtime <string>` | `js` | Runtime: js, python or wasm. |

Calls `createFunction`.

## cs fn delete

Delete a function, its versions, aliases and triggers.

```text
cs fn delete <name>
```

Calls `deleteFunction`.

## cs fn deploy

Create the function of a directory if needed, upload its code and publish it.

```text
cs fn deploy [<dir>] [flags]
```

Deploy the function in a directory, the current one by default: read its manifest.json, create the function when it does not exist, upload a draft of its files (the manifest, the entry file of its runtime and the files its imports name by path), and publish it as a new version, which --alias then points at. The name of the function is the one of --name, or else the name in the manifest, or else the name of the directory.

Examples:

```bash
cs fn deploy examples/hello --alias prod --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--alias <string>` |  | Alias to point at the new version. |
| `--env <stringArray>` |  | Variable of the function as NAME=VALUE; repeat for more. |
| `--invoke-cadence-roles <strings>` |  | Roles allowed to invoke from Cadence, comma separated. |
| `--invoke-http-roles <strings>` |  | Roles allowed to invoke through the API and the gateway, comma separated; without any, nobody can. |
| `--invoke-schedule-roles <strings>` |  | Roles allowed to invoke from a schedule, comma separated. |
| `--max-concurrency <int>` |  | Runs of the version at once (default: limits.maxConcurrency of the manifest). |
| `--memory-mb <int>` |  | Memory in MiB (default: limits.memoryMb of the manifest). |
| `--name <string>` |  | Name of the function (default: the name in the manifest, or else the name of the directory). |
| `--secret <stringArray>` |  | Secret of the function: NAME, NAME=provider/path or NAME=provider/path#json-field:<key>; repeat for more. |
| `--sign-key <string>` |  | Sign the publish with this key file, which cs signing-key rotate --out writes. |
| `--timeout-ms <int>` |  | Timeout in milliseconds (default: limits.timeoutMs of the manifest). |

Calls `getFunction`, `createFunction`, `uploadDraft`, `publishVersion`.

## cs fn get

Show a function, its aliases and its latest version.

```text
cs fn get <name>
```

Calls `getFunction`.

## cs fn init

Write a new function from a template.

```text
cs fn init <dir> [flags]
```

Write a new function into a directory, created if needed: its manifest.json, the code of a template and the declarations of what its runtime gives it, cs.d.ts for js and cs.pyi, the module cs, for python; the npm package @osvaldoandrade/sous-function ships the same declarations for js. A wasm function is a Rust crate on the crate sous-function of this release, Cargo.toml and src/lib.rs, with a README on building module.wasm. The name of the function is that of the directory.

Examples:

```bash
cs fn init hello
cs fn init greeter --runtime python
cs fn init nightly --template scheduled-job
cs fn init --list
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--list` |  | List the templates of every runtime. |
| `--runtime <string>` | `js` | Runtime: js, python or wasm. |
| `--template <string>` | `http-handler` | Template (see --list). |

## cs fn list

List the functions of the namespace.

```text
cs fn list
```

Calls `listFunctions`.

## cs fn rollback

Point an alias back at the version before the one it points at.

```text
cs fn rollback <name> [flags]
```

Point an alias back at an earlier version: the newest version older than the one it points at, or the version --to names.

Examples:

```bash
cs fn rollback hello --alias prod
cs fn rollback hello --alias prod --to 3
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--alias <string>` | `prod` | Alias to move. |
| `--to <int>` |  | Version to point the alias at (default: the one before its version). |

Calls `getAlias`, `listVersions`, `setAlias`.

## cs fn sbom

Print the CycloneDX SBOM of a version.

```text
cs fn sbom <name> <version>
```

Calls `getVersionSBOM`.

## cs fn test

Run the function of a directory on this machine.

```text
cs fn test [<dir>] [flags]
```

Run the function in a directory, the current one by default, on the runtime its manifest names, with the limits and the capability checks of the platform, and print its outcome as cs invoke prints it; its log goes to standard error.

Without --stack the run is offline, as the tenant local: a call of the function to cs.kv, cs.codeq, cs.http or Cadence (cs.cadence.startWorkflow and the calls beside it) fails with an error that says so.

With --stack the function still runs on this machine, and those calls reach the services of a Sous installation: the one whose server the file configures, such as the file make stack-config prints for the local stack. The file holds the credentials of the installation, so this is for a stack of one's own. The function runs as --tenant, in the namespace of --namespace. cs.kv reads and writes the keys of that tenant, the ones its deployed functions see, and cs.codeq.publish publishes to its topics; the platform's own topics are refused. cs.http.fetch makes real requests, under the manifest's allowHosts, the egress policy of the tenant and the block of private addresses. The calls to Cadence start and talk to real workflows, of the Cadence the file names (cs_cadence_poller.cadence.addr), on the domains it gives the tenant (cs_cadence_poller.tenant_domains); a file that names no Cadence fails them with CS_CADENCE_UNAVAILABLE.

The imports the manifest names by path are resolved as a publish resolves them; a function that imports by url is tested with cs fn deploy and cs invoke.

cs.invoke works in neither: cs fn test runs one function, and a function that calls others is tested with cs fn deploy and cs invoke. A cs-python function needs a python3 on the PATH.

Examples:

```bash
cs fn test examples/hello --event examples/hello/event.json
cs fn test . --data '{"name":"ada"}' --trigger http --env GREETING=hi
cs fn test . --stack .stack/run/sous.yaml --tenant acme-dev
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--data <string>` |  | The event, in JSON. |
| `--env <stringArray>` |  | Variable of the function as NAME=VALUE; repeat for more. |
| `--event <string>` |  | File with the event, in JSON; - reads standard input. |
| `--stack <string>` |  | Configuration file of a Sous server, whose services the function then reaches. |
| `--tenant <string>` |  | Tenant the function runs as with --stack (default: $CS_TENANT, or the profile's). |
| `--trigger <string>` | `api` | Trigger the run comes from: api, http, schedule, subscription, cadence, invoke. |

## cs fn versions

List the versions of a function, or show one.

```text
cs fn versions <name> [<version>]
```

Calls `listVersions`, `getVersion`.

## cs http

Send an HTTP request to a function through the gateway.

```text
cs http <function>@<alias|version>[/<path>] [flags]
```

Send an HTTP request to a version of a function through the HTTP gateway, with the token of the profile, and print the answer of the function: its body as text, or its status, headers and body with -o json. The method is POST when there is a body, GET otherwise. Whatever status the function answers, the command exits 0, unless --fail makes an answer outside 2xx exit 3, as a function that failed; an error of the gateway itself ends it as any error of the API does.

Examples:

```bash
cs http hello@prod
cs http hello@prod/orders/7 -X PUT -d @order.json -H 'Content-Type: application/json'
cs http hello@prod --fail
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `-d`, `--data <string>` |  | Body of the request, or @file to read it from a file. |
| `--fail` |  | Exit 3 when the function answers with a status outside 2xx. |
| `-H`, `--header <stringArray>` |  | Header of the request as 'Name: value'; repeat for more. |
| `--idempotency-key <string>` |  | Run the function once for this key, however often the request is sent. |
| `-X`, `--method <string>` |  | HTTP method (default: POST with a body, GET without). |

Calls `invokeWebGet`, `invokeWebPost`, `invokeWebPut`, `invokeWebPatch`, `invokeWebDelete`, `invokeWebPathGet`, `invokeWebPathPost`, `invokeWebPathPut`, `invokeWebPathPatch`, `invokeWebPathDelete`.

## cs info

Show the server: its version, its limits and what it can do.

```text
cs info
```

Show the server of the profile: its version, its limits and what it can do. It needs no login: only the URL of the profile, or CS_API_URL.

Calls `getInfo`.

## cs invoke

Run a function and print what it answered.

```text
cs invoke <function>@<alias|version> [flags]
```

Run a version of a function through the control plane and print its outcome. The command exits 3 when the function ran and failed. With --async the invocation is queued and its activation printed; --wait then waits for it to end.

Examples:

```bash
cs invoke hello@prod --event examples/hello/event.json
cs invoke hello@3 --data '{"name":"ada"}'
cs invoke hello@prod --async --wait
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--async` |  | Queue the invocation and print its activation. |
| `--data <string>` |  | The event, in JSON. |
| `--event <string>` |  | File with the event, in JSON; - reads standard input. |
| `--idempotency-key <string>` |  | Run the invocation once for this key, however often it is sent. |
| `--wait` |  | With --async, wait for the activation to end and print it. |

Calls `invokeFunction`, `getActivation`.

## cs logs

Print the log of an activation.

```text
cs logs <activation> [flags]
```

Print the log of an activation, every page of it. With --follow, wait for the lines of an activation that has not ended yet, which come as they are written when its function's log is live, and stop when it ends or at Ctrl-C. With -o json each line is a JSON object {offset, line} of its own.

Examples:

```bash
cs logs 6f1c0d9e-8a1b-4a4e-9d55-2f8f3c4b9a10
cs logs 6f1c0d9e-8a1b-4a4e-9d55-2f8f3c4b9a10 --follow
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `-f`, `--follow` |  | Wait for new lines until the activation ends. |

Calls `getActivationLogs`.

## cs namespace

List the namespaces of the tenant.

| Command | Does |
| --- | --- |
| [`cs namespace list`](#cs-namespace-list) | List the namespaces of the tenant. |

## cs namespace list

List the namespaces of the tenant.

```text
cs namespace list
```

Calls `listNamespaces`.

## cs profile

List, show, choose and delete the profiles of cs.

| Command | Does |
| --- | --- |
| [`cs profile delete`](#cs-profile-delete) | Delete a profile and its credential, from the file or the keychain. |
| [`cs profile list`](#cs-profile-list) | List the profiles; the one a command uses without --profile is marked *. |
| [`cs profile show`](#cs-profile-show) | Show a profile, the one in use by default, without its credential. |
| [`cs profile use`](#cs-profile-use) | Use a profile for the commands that name none with --profile or CS_PROFILE. |

## cs profile delete

Delete a profile and its credential, from the file or the keychain.

```text
cs profile delete <name>
```

## cs profile list

List the profiles; the one a command uses without --profile is marked *.

```text
cs profile list
```

## cs profile show

Show a profile, the one in use by default, without its credential.

```text
cs profile show [<name>]
```

## cs profile use

Use a profile for the commands that name none with --profile or CS_PROFILE.

```text
cs profile use <name>
```

## cs publish

Upload the code of a function and publish it as its next version.

```text
cs publish <function> [<dir>] [flags]
```

Upload the function in a directory, the current one by default, as a draft of a function that exists, and publish the draft as its next version, as cs fn deploy does but for a function that is not there. With --sign-key the publish carries the signature of the version, which an installation with plugins.signing.required needs; cs signing-key rotate --out writes the key.

Examples:

```bash
cs publish hello examples/hello --alias prod --invoke-http-roles cs:function:invoke:api
cs publish hello . --sign-key acme.key
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--alias <string>` |  | Alias to point at the new version. |
| `--env <stringArray>` |  | Variable of the function as NAME=VALUE; repeat for more. |
| `--invoke-cadence-roles <strings>` |  | Roles allowed to invoke from Cadence, comma separated. |
| `--invoke-http-roles <strings>` |  | Roles allowed to invoke through the API and the gateway, comma separated; without any, nobody can. |
| `--invoke-schedule-roles <strings>` |  | Roles allowed to invoke from a schedule, comma separated. |
| `--max-concurrency <int>` |  | Runs of the version at once (default: limits.maxConcurrency of the manifest). |
| `--memory-mb <int>` |  | Memory in MiB (default: limits.memoryMb of the manifest). |
| `--secret <stringArray>` |  | Secret of the function: NAME, NAME=provider/path or NAME=provider/path#json-field:<key>; repeat for more. |
| `--sign-key <string>` |  | Sign the publish with this key file, which cs signing-key rotate --out writes. |
| `--timeout-ms <int>` |  | Timeout in milliseconds (default: limits.timeoutMs of the manifest). |

Calls `getFunction`, `uploadDraft`, `publishVersion`.

## cs schedule

Run functions at intervals or on cron rules.

| Command | Does |
| --- | --- |
| [`cs schedule create`](#cs-schedule-create) | Run a function at an interval or on a cron rule. |
| [`cs schedule delete`](#cs-schedule-delete) | Delete a schedule. |
| [`cs schedule get`](#cs-schedule-get) | Show a schedule. |
| [`cs schedule list`](#cs-schedule-list) | List the schedules of the namespace. |
| [`cs schedule update`](#cs-schedule-update) | Replace the rule of a schedule and what it runs. |

## cs schedule create

Run a function at an interval or on a cron rule.

```text
cs schedule create <name> [flags]
```

Examples:

```bash
cs schedule create reconcile --function reconcile@prod --every 30s
cs schedule create nightly --function report@prod --cron '0 3 * * *' --tz Europe/Lisbon
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--cron <string>` |  | Cron rule of five fields, instead of --every. |
| `--data <string>` |  | The event of each run, in JSON. |
| `--every <seconds>` |  | Interval, such as 30s or 5m, or a number of seconds. |
| `--function <string>` |  | Function to run, as <function>@<alias\|version>. |
| `--jitter <seconds>` |  | Most a tick may be delayed, such as 5s; the delay is always the same for one schedule. |
| `--overlap <string>` | `skip` | What a tick does while the last run goes on: skip, queue or parallel. |
| `--payload <string>` |  | File with the event of each run, in JSON; - reads standard input. |
| `--tz <string>` |  | IANA time zone of the cron rule (default: UTC). |

Calls `createSchedule`.

## cs schedule delete

Delete a schedule.

```text
cs schedule delete <name>
```

Calls `deleteSchedule`.

## cs schedule get

Show a schedule.

```text
cs schedule get <name>
```

Calls `getSchedule`.

## cs schedule list

List the schedules of the namespace.

```text
cs schedule list
```

Calls `listSchedules`.

## cs schedule update

Replace the rule of a schedule and what it runs.

```text
cs schedule update <name> [flags]
```

Replace the rule of a schedule, its overlap policy, its function and its event.

The flags are those of cs schedule create, and one left out takes its default as there: the schedule is replaced, not patched. Its name, its time of creation and whether it is enabled stay.

Examples:

```bash
cs schedule update nightly --function report@prod --cron '0 4 * * *' --tz Europe/Lisbon
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--cron <string>` |  | Cron rule of five fields, instead of --every. |
| `--data <string>` |  | The event of each run, in JSON. |
| `--every <seconds>` |  | Interval, such as 30s or 5m, or a number of seconds. |
| `--function <string>` |  | Function to run, as <function>@<alias\|version>. |
| `--jitter <seconds>` |  | Most a tick may be delayed, such as 5s; the delay is always the same for one schedule. |
| `--overlap <string>` | `skip` | What a tick does while the last run goes on: skip, queue or parallel. |
| `--payload <string>` |  | File with the event of each run, in JSON; - reads standard input. |
| `--tz <string>` |  | IANA time zone of the cron rule (default: UTC). |

Calls `updateSchedule`.

## cs signing-key

Manage the keys the tenant signs its versions with.

| Command | Does |
| --- | --- |
| [`cs signing-key active`](#cs-signing-key-active) | Show the public half of the active signing key. |
| [`cs signing-key revoke`](#cs-signing-key-revoke) | Revoke a signing key: the versions it signed stop running. |
| [`cs signing-key rotate`](#cs-signing-key-rotate) | Make a new signing key for the tenant. |

## cs signing-key active

Show the public half of the active signing key.

```text
cs signing-key active
```

Calls `getActiveSigningKey`.

## cs signing-key revoke

Revoke a signing key: the versions it signed stop running.

```text
cs signing-key revoke <kid>
```

Calls `revokeSigningKey`.

## cs signing-key rotate

Make a new signing key for the tenant.

```text
cs signing-key rotate [flags]
```

Make a new Ed25519 key pair for the tenant, which signs the versions published from then on. The private key is in this answer only: --out writes the key to a file readable by the user alone, for cs publish --sign-key, and prints its public half.

Examples:

```bash
cs signing-key rotate --out acme.key
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--out <string>` |  | Write the key pair to this file, mode 0600, instead of printing the private key. |

Calls `rotateSigningKey`.

## cs subscription

Run functions for the messages of codeQ topics (also cs codeq subscription).

| Command | Does |
| --- | --- |
| [`cs subscription create`](#cs-subscription-create) | Run a function for each message on a codeQ topic. |
| [`cs subscription delete`](#cs-subscription-delete) | Delete a subscription. |
| [`cs subscription disable`](#cs-subscription-disable) | Stop running the function of a subscription; its messages wait on the topic. |
| [`cs subscription enable`](#cs-subscription-enable) | Run the function of a subscription again. |
| [`cs subscription get`](#cs-subscription-get) | Show a subscription. |
| [`cs subscription list`](#cs-subscription-list) | List the subscriptions of the namespace. |
| [`cs subscription update`](#cs-subscription-update) | Replace what a subscription consumes and runs. |

## cs subscription create

Run a function for each message on a codeQ topic.

```text
cs subscription create <name> [flags]
```

Examples:

```bash
cs subscription create orders --topic orders.created --function fulfil@prod
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--filter <string>` |  | Expression a message must match (default: every message). |
| `--function <string>` |  | Function to run for each message, as <function>@<alias\|version>. |
| `--max-concurrency <int>` |  | Messages handled at once in unordered mode. |
| `--mode <string>` | `ordered` | ordered, one message at a time, or unordered. |
| `--topic <string>` |  | codeQ topic to consume. |

Calls `createSubscription`.

## cs subscription delete

Delete a subscription.

```text
cs subscription delete <name>
```

Calls `deleteSubscription`.

## cs subscription disable

Stop running the function of a subscription; its messages wait on the topic.

```text
cs subscription disable <name>
```

Calls `disableSubscription`.

## cs subscription enable

Run the function of a subscription again.

```text
cs subscription enable <name>
```

Calls `enableSubscription`.

## cs subscription get

Show a subscription.

```text
cs subscription get <name>
```

Calls `getSubscription`.

## cs subscription list

List the subscriptions of the namespace.

```text
cs subscription list
```

Calls `listSubscriptions`.

## cs subscription update

Replace what a subscription consumes and runs.

```text
cs subscription update <name> [flags]
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--filter <string>` |  | Expression a message must match (default: every message). |
| `--function <string>` |  | Function to run for each message, as <function>@<alias\|version>. |
| `--max-concurrency <int>` |  | Messages handled at once in unordered mode. |
| `--mode <string>` | `ordered` | ordered, one message at a time, or unordered. |
| `--topic <string>` |  | codeQ topic to consume. |

Calls `updateSubscription`.

## cs version

Print the version of cs.

```text
cs version
```

## cs worker

Run functions for Cadence task lists (also cs cadence worker).

| Command | Does |
| --- | --- |
| [`cs worker create`](#cs-worker-create) | Run functions as the activities or workflows of a Cadence task list. |
| [`cs worker delete`](#cs-worker-delete) | Delete a worker binding. |
| [`cs worker get`](#cs-worker-get) | Show a worker binding. |
| [`cs worker list`](#cs-worker-list) | List the worker bindings of the namespace. |
| [`cs worker update`](#cs-worker-update) | Replace a worker binding. |

## cs worker create

Run functions as the activities or workflows of a Cadence task list.

```text
cs worker create <name> [flags]
```

Examples:

```bash
cs worker create payments --domain payments --tasklist payments-activities \
  --worker-id sous-1 --activity ChargeCard=charge@prod
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--activity <stringArray>` |  | Activity or workflow type and the function that runs it, as <type>=<function>@<alias\|version>; repeat for more. |
| `--disabled` |  | Keep the binding without polling for it. |
| `--domain <string>` |  | Cadence domain. |
| `--input-codec <string>` |  | Codec of the input: json, msgpack or raw (default: json). |
| `--kind <string>` | `activity` | What the task list carries: activity or workflow. |
| `--max-inflight <int>` |  | Most tasks in flight (default: the platform's). |
| `--output-codec <string>` |  | Codec of the output: json, msgpack or raw (default: json). |
| `--pollers <int>` |  | Pollers of activity tasks (default: 1). |
| `--tasklist <string>` |  | Cadence task list. |
| `--worker-id <string>` |  | Identity of the worker in Cadence. |

Calls `createWorkerBinding`.

## cs worker delete

Delete a worker binding.

```text
cs worker delete <name>
```

Calls `deleteWorkerBinding`.

## cs worker get

Show a worker binding.

```text
cs worker get <name>
```

Calls `getWorkerBinding`.

## cs worker list

List the worker bindings of the namespace.

```text
cs worker list
```

Calls `listWorkerBindings`.

## cs worker update

Replace a worker binding.

```text
cs worker update <name> [flags]
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--activity <stringArray>` |  | Activity or workflow type and the function that runs it, as <type>=<function>@<alias\|version>; repeat for more. |
| `--disabled` |  | Keep the binding without polling for it. |
| `--domain <string>` |  | Cadence domain. |
| `--input-codec <string>` |  | Codec of the input: json, msgpack or raw (default: json). |
| `--kind <string>` | `activity` | What the task list carries: activity or workflow. |
| `--max-inflight <int>` |  | Most tasks in flight (default: the platform's). |
| `--output-codec <string>` |  | Codec of the output: json, msgpack or raw (default: json). |
| `--pollers <int>` |  | Pollers of activity tasks (default: 1). |
| `--tasklist <string>` |  | Cadence task list. |
| `--worker-id <string>` |  | Identity of the worker in Cadence. |

Calls `updateWorkerBinding`.
