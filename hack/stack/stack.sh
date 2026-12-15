#!/usr/bin/env bash
# Runs the real services Sous depends on as local processes, built from the
# releases pinned in versions.env. No container runtime is needed.
#
#   hack/stack/stack.sh up      build (first run), start and bootstrap
#   hack/stack/stack.sh token   print a Tikti access token for the dev tenant
#   hack/stack/stack.sh env     print the variables the stack tests read
#   hack/stack/stack.sh down    stop everything
#
# This step of the stack covers identity: Redis (Tikti's storage) and Tikti.
# codeQ and CefasDB join it as Sous is moved onto them.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=versions.env
source "$ROOT/hack/stack/versions.env"

STATE="${SOUS_STACK_DIR:-$ROOT/.stack}"
SRC="$STATE/src"; BIN="$STATE/bin"; RUN="$STATE/run"
REDIS_PORT="${SOUS_STACK_REDIS_PORT:-16379}"
TIKTI_PORT="${SOUS_STACK_TIKTI_PORT:-18081}"
TIKTI_URL="http://127.0.0.1:$TIKTI_PORT"
TENANT="${SOUS_STACK_TENANT:-acme-dev}"
EMAIL="${SOUS_STACK_EMAIL:-dev@example.com}"
AUDIENCE="sous"
# The actions Sous authorizes are scopes of the "sous" client in Tikti.
SCOPES="cs:function:create,cs:function:read,cs:function:delete,cs:function:draft,cs:function:publish,cs:function:alias,cs:function:invoke:api,cs:function:invoke:http,cs:activation:read"

die() { echo "stack: $*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "$1 is required ($2)"; }
alive() { [ -f "$RUN/$1.pid" ] && kill -0 "$(cat "$RUN/$1.pid")" 2>/dev/null; }
secret() { # secret <file> <hex-bytes>: create once, reuse afterwards
  [ -s "$RUN/$1" ] || (umask 077; openssl rand -hex "$2" > "$RUN/$1"); cat "$RUN/$1"
}

build_tikti() {
  [ -x "$BIN/tikti" ] && [ "$(cat "$BIN/tikti.ref" 2>/dev/null)" = "$TIKTI_REF" ] && return
  need git "to fetch Tikti"; need go "to build Tikti"
  rm -rf "$SRC/tikti"; mkdir -p "$SRC" "$BIN"
  git -c advice.detachedHead=false clone -q --depth 1 --branch "$TIKTI_REF" "$TIKTI_REPO" "$SRC/tikti"
  (cd "$SRC/tikti" && GOFLAGS=-mod=mod go build -o "$BIN/" ./cmd/tikti ./cmd/tikti-bootstrap)
  echo "$TIKTI_REF" > "$BIN/tikti.ref"
}

up() {
  need redis-server "Tikti stores its state in Redis"; need openssl "to create local secrets"; need curl "to check readiness"
  mkdir -p "$RUN/redis"
  build_tikti

  if ! alive redis; then
    redis-server --port "$REDIS_PORT" --bind 127.0.0.1 --dir "$RUN/redis" --appendonly yes > "$RUN/redis.log" 2>&1 &
    echo $! > "$RUN/redis.pid"
  fi
  for _ in $(seq 1 50); do redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 && break; sleep 0.1; done
  redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 || die "redis did not start, see $RUN/redis.log"

  [ -s "$RUN/jwks.pem" ] || (umask 077; openssl genrsa -out "$RUN/jwks.pem" 2048 2>/dev/null)
  export REDIS_ADDR="127.0.0.1:$REDIS_PORT" ISSUER_BASE_URL="$TIKTI_URL" DEFAULT_AUDIENCE=tikti JWKS_KEY_ID=local-1
  export JWT_SECRET; JWT_SECRET="$(secret jwt-secret 32)"
  export API_KEY; API_KEY="$(secret api-key 24)"
  export JWKS_PRIVATE_KEY_FILE="$RUN/jwks.pem"
  local password; password="$(secret dev-password 12)"

  TIKTI_BOOTSTRAP_ACKNOWLEDGE_IDEMPOTENT=true TIKTI_BOOTSTRAP_TENANT_ID="$TENANT" TIKTI_BOOTSTRAP_TENANT_NAME="Local development" \
    TIKTI_BOOTSTRAP_EMAIL="$EMAIL" TIKTI_BOOTSTRAP_PASSWORD="$password" TIKTI_BOOTSTRAP_AUDIENCE="$AUDIENCE" TIKTI_BOOTSTRAP_SCOPES="$SCOPES" \
    "$BIN/tikti-bootstrap" > "$RUN/tikti-bootstrap.log" 2>&1 || die "tikti-bootstrap failed: $(tail -1 "$RUN/tikti-bootstrap.log")"

  if ! alive tikti; then
    sed "s/^port: .*/port: $TIKTI_PORT/" "$SRC/tikti/config/tikti.yaml" > "$RUN/tikti.yaml"
    "$BIN/tikti" -f "$RUN/tikti.yaml" > "$RUN/tikti.log" 2>&1 &
    echo $! > "$RUN/tikti.pid"
  fi
  for _ in $(seq 1 100); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$TIKTI_URL/readyz")" = 200 ] && break; sleep 0.1; done
  [ "$(curl -s -o /dev/null -w '%{http_code}' "$TIKTI_URL/readyz")" = 200 ] || die "tikti did not become ready, see $RUN/tikti.log"

  echo "stack: Tikti $TIKTI_REF ready at $TIKTI_URL (tenant $TENANT, user $EMAIL, audience $AUDIENCE)"
}

json_field() { python3 -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1],""))' "$1"; }

identity_token() {
  curl -fsS -X POST "$TIKTI_URL/v1/accounts/signIn" -H 'Content-Type: application/json' \
    -d "{\"email\":\"$EMAIL\",\"password\":\"$(cat "$RUN/dev-password")\",\"returnSecureToken\":true}" | json_field idToken
}

token() {
  alive tikti || die "the stack is not running; run '$0 up' first"
  curl -fsS -X POST "$TIKTI_URL/v1/accounts/token/exchange" -H "X-API-Key: $(cat "$RUN/api-key")" -H 'Content-Type: application/json' \
    -d "{\"idToken\":\"$(identity_token)\",\"audience\":\"$AUDIENCE\",\"tenantId\":\"$TENANT\"}" | json_field accessToken
}

print_env() {
  alive tikti || die "the stack is not running; run '$0 up' first"
  echo "SOUS_STACK_TIKTI_URL=$TIKTI_URL"
  echo "SOUS_STACK_AUDIENCE=$AUDIENCE"
  echo "SOUS_STACK_TENANT=$TENANT"
  echo "SOUS_STACK_ACCESS_TOKEN=$(token)"
  echo "SOUS_STACK_IDENTITY_TOKEN=$(identity_token)"
}

down() {
  for svc in tikti redis; do
    if alive "$svc"; then kill "$(cat "$RUN/$svc.pid")" 2>/dev/null || true; fi
    rm -f "$RUN/$svc.pid"
  done
  echo "stack: stopped"
}

case "${1:-}" in
  up) up ;;
  token) token ;;
  env) print_env ;;
  down) down ;;
  *) die "usage: $0 up|token|env|down" ;;
esac
