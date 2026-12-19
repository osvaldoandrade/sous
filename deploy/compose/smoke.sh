#!/usr/bin/env bash
# Proves that the Compose stack serves a user: it logs the CLI in with the API
# key of the development tenant, publishes a function, and calls it through
# the control plane and through the HTTP gateway.
#
#   make compose-up && make test-compose
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CONTROL="http://127.0.0.1:${SOUS_CONTROL_PORT:-8080}"
GATEWAY="http://127.0.0.1:${SOUS_GATEWAY_PORT:-8081}"
compose() { docker compose --env-file "$ROOT/hack/stack/versions.env" -f "$ROOT/deploy/compose/compose.yaml" "$@"; }
die() { echo "compose smoke: $*" >&2; exit 1; }
field() { # field <path>: read one field of a JSON answer, such as result.body
  python3 -c 'import json,sys
value = json.load(sys.stdin)
for key in sys.argv[1].split("."): value = value[key]
print(value)' "$1"
}

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
(cd "$ROOT" && go build -o "$WORK/cs" ./cmd/cs-cli)
# The session of this run is kept apart from the user's own.
cs() { HOME="$WORK/home" XDG_CONFIG_HOME="$WORK/home/.config" "$WORK/cs" "$@"; }
mkdir -p "$WORK/home"

compose run --rm --no-deps -T setup credential | cs auth login --api-url "$CONTROL" > /dev/null || die "the login failed"
tenant="$(cs auth whoami | sed -n 's/^tenant: *//p')"
[ "$tenant" = acme-dev ] || die "logged in as tenant '$tenant', want acme-dev"

name="smoke_$(date +%s)"
answer="hello from $name"
cs fn init "$WORK/fn" > /dev/null
cat > "$WORK/fn/function.js" <<JS
export default async function(event, ctx){
  cs.log.info("smoke run");
  return { statusCode: 200, body: "$answer" };
}
JS
cs fn create "$name" > /dev/null
draft="$(cs fn draft upload "$name" --path "$WORK/fn" | field draft_id)"
cs fn publish "$name" --draft "$draft" --alias prod --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http > /dev/null

invocation="$(cs fn invoke "$name@prod")"
[ "$(field result.body <<< "$invocation")" = "$answer" ] || die "the control plane answered: $invocation"
cs fn logs --activation "$(field activation_id <<< "$invocation")" | grep -q "smoke run" || die "the log of the invocation is missing"

through_gateway="$(curl -fsS -X POST -H "Authorization: Bearer $(cs auth token)" -H 'Content-Type: application/json' -d '{}' \
  "$GATEWAY/v1/web/$tenant/default/$name/prod")" || die "the gateway refused the call"
[ "$through_gateway" = "$answer" ] || die "the gateway answered: $through_gateway"

echo "compose smoke: ok (tenant $tenant, function $name)"
