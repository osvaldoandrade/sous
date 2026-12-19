#!/usr/bin/env bash
# Starts Sous with Tikti, CefasDB and codeQ in Docker Compose, logs bin/cs in
# as the development tenant, and publishes and invokes examples/hello the way
# a user would. Running it again reuses what is running and publishes the
# next version.
#
#   make quickstart
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
CS="$ROOT/bin/cs"
say() { printf '\n==> %s\n' "$*"; }

say "Building bin/cs and starting the stack (the first time builds every image; it takes minutes)"
make --no-print-directory build >/dev/null
make --no-print-directory compose-up

say "Logging bin/cs in as the development tenant"
make --no-print-directory compose-login

say "Publishing examples/hello"
# Creating a function that exists, with the same runtime, answers with it:
# a second run publishes the next version.
"$CS" fn create hello >/dev/null
draft="$("$CS" fn draft upload hello --path examples/hello -o json | sed -n 's/.*"draft_id": *"\([^"]*\)".*/\1/p')"
[ -n "$draft" ] || { echo "the draft upload answered no draft_id" >&2; exit 1; }
# Who may invoke a version is part of publishing it: without roles, nobody
# may. These are scopes the development tenant's key carries.
"$CS" fn publish hello --draft "$draft" --alias prod --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http

say "Invoking hello@prod"
"$CS" fn invoke hello@prod --event examples/hello/event.json

cat <<'TXT'

Sous is running. Next:

  bin/cs help                          every command
  bin/cs fn logs --activation <id>     the log of the call above (its activation_id)
  examples/README.md                   more functions to publish
  make compose-down                    stop (make compose-reset also deletes the data)
TXT
