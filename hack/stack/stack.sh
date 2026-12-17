#!/usr/bin/env bash
# Runs the real services Sous depends on as local processes, built from the
# releases pinned in versions.env. No container runtime is needed.
#
#   hack/stack/stack.sh up      build (first run), start and bootstrap
#   hack/stack/stack.sh token   print a Tikti access token for the dev tenant
#   hack/stack/stack.sh config  write a Sous configuration for this stack
#   hack/stack/stack.sh env     print the variables the stack tests read
#   hack/stack/stack.sh down    stop everything
#
# It runs Tikti (identity) with the Redis it stores its state in, CefasDB (the
# database) and codeQ (the queue). CefasDB and codeQ accept only tokens of this
# Tikti, as in a real installation.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=versions.env
source "$ROOT/hack/stack/versions.env"

STATE="${SOUS_STACK_DIR:-$ROOT/.stack}"
SRC="$STATE/src"; BIN="$STATE/bin"; RUN="$STATE/run"
REDIS_PORT="${SOUS_STACK_REDIS_PORT:-16379}"
TIKTI_PORT="${SOUS_STACK_TIKTI_PORT:-18081}"
CODEQ_PORT="${SOUS_STACK_CODEQ_PORT:-18082}"
CEFASDB_PORT="${SOUS_STACK_CEFASDB_PORT:-18083}"
CEFASDB_HTTP_PORT="${SOUS_STACK_CEFASDB_HTTP_PORT:-18084}"
TIKTI_URL="http://127.0.0.1:$TIKTI_PORT"
CODEQ_URL="http://127.0.0.1:$CODEQ_PORT"
CEFASDB_ADDR="127.0.0.1:$CEFASDB_PORT"
# The tenant that runs functions, and a second one to prove isolation.
TENANT="${SOUS_STACK_TENANT:-acme-dev}"
OTHER_TENANT="globex-dev"
# Sous keeps its own queues, and its access to the database, in a tenant that
# nobody else belongs to.
PLATFORM_TENANT="sous-platform"
EMAIL="${SOUS_STACK_EMAIL:-dev@example.com}"
AUDIENCE="sous"
CODEQ_AUDIENCE="codeq-producer"
CEFASDB_AUDIENCE="cefasdb"
# The actions Sous authorizes are scopes of the "sous" client in Tikti. The
# dev user gets all of them except cs:tenant:signing-key:rotate, which the
# stack tests use to prove that an action without its scope is refused.
SCOPES="cs:function:create,cs:function:read,cs:function:delete,cs:function:draft:upload,cs:function:publish,cs:function:alias:set"
SCOPES="$SCOPES,cs:function:invoke:api,cs:function:invoke:http,cs:activation:read,cs:audit:read,cs:egress:policy:read,cs:egress:policy:write"
SCOPES="$SCOPES,cs:schedule:create,cs:schedule:delete,cs:subscription:create,cs:subscription:read,cs:subscription:delete"
SCOPES="$SCOPES,cs:cadence:worker:create,cs:cadence:worker:delete,cs:tenant:signing-key:read"
CODEQ_SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:abandon","codeq:result"]'
# What Sous does in CefasDB: create its tables and work on them, no others.
CEFASDB_SCOPES='["cefas:table:create","cefas:table:describe"'
for table in sous_registry sous_activations sous_kv; do
  for action in item:read item:write query; do CEFASDB_SCOPES="$CEFASDB_SCOPES,\"cefas:$action:$table\""; done
done
CEFASDB_SCOPES="$CEFASDB_SCOPES]"

die() { echo "stack: $*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "$1 is required ($2)"; }
alive() { [ -f "$RUN/$1.pid" ] && kill -0 "$(cat "$RUN/$1.pid")" 2>/dev/null; }
secret() { # secret <file> <hex-bytes>: create once, reuse afterwards
  [ -s "$RUN/$1" ] || (umask 077; openssl rand -hex "$2" > "$RUN/$1"); cat "$RUN/$1"
}
json_field() { # json_field <name>: read one field of a JSON answer, or stop if there is no answer
  python3 -c 'import json,sys
try: print(json.load(sys.stdin)[sys.argv[1]])
except (ValueError, KeyError): sys.exit("stack: the answer has no field "+sys.argv[1])' "$1"
}
free_port() { # free_port <port> <name>: a process we did not start must not answer for ours
  if (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; then die "port $1 is in use by another process, $2 cannot start"; fi
}
wait_for() { # wait_for <name> <url>
  for _ in $(seq 1 100); do curl -fsS -o /dev/null "$2" 2>/dev/null && return; sleep 0.1; done
  die "$1 did not become ready, see $RUN/$1.log"
}

build() { # build <name> <repo> <ref> <package>...: clone and build a pinned release once
  local name="$1" repo="$2" ref="$3"; shift 3
  [ -x "$BIN/$name" ] && [ "$(cat "$BIN/$name.ref" 2>/dev/null)" = "$ref" ] && return
  need git "to fetch $name"; need go "to build $name"
  echo "stack: building $name $ref"
  rm -rf "${SRC:?}/$name"; mkdir -p "$SRC" "$BIN"
  git -c advice.detachedHead=false clone -q --depth 1 --branch "$ref" "$repo" "$SRC/$name"
  (cd "$SRC/$name" && for pkg in "$@"; do GOFLAGS=-mod=mod go build -o "$BIN/${pkg##*=}" "${pkg%%=*}"; done)
  echo "$ref" > "$BIN/$name.ref"
}

bootstrap() { # bootstrap <tenant> <email> <audience> <scopes>
  TIKTI_BOOTSTRAP_ACKNOWLEDGE_IDEMPOTENT=true TIKTI_BOOTSTRAP_TENANT_ID="$1" TIKTI_BOOTSTRAP_TENANT_NAME="$1" \
    TIKTI_BOOTSTRAP_EMAIL="$2" TIKTI_BOOTSTRAP_PASSWORD="$(secret dev-password 12)" TIKTI_BOOTSTRAP_AUDIENCE="$3" TIKTI_BOOTSTRAP_SCOPES="$4" \
    "$BIN/tikti-bootstrap" > "$RUN/tikti-bootstrap.log" 2>&1 || die "tikti-bootstrap failed: $(tail -1 "$RUN/tikti-bootstrap.log")"
}

# Tikti limits sign-ins and exchanges per minute, so the tokens of the local
# users are reused for ten minutes.
cached() { # cached <file> <command>...
  local file="$RUN/$1"; shift
  if [ -z "$(find "$file" -size +0 -mmin -10 2>/dev/null)" ]; then
    (umask 077; "$@" > "$file") || { rm -f "$file"; return 1; }
  fi
  cat "$file"
}

sign_in() { # sign_in <email>
  curl -fsS -X POST "$TIKTI_URL/v1/accounts/signIn" -H 'Content-Type: application/json' \
    -d "{\"email\":\"$1\",\"password\":\"$(cat "$RUN/dev-password")\",\"returnSecureToken\":true}" | json_field idToken
}

identity_token() { cached "identity-${1%%@*}.token" sign_in "$1"; } # identity_token <email>

exchange() { # exchange <tenant> <email> <audience>
  local identity; identity="$(identity_token "$2")" || die "could not sign in as $2"
  curl -fsS -X POST "$TIKTI_URL/v1/accounts/token/exchange" -H "X-API-Key: $(cat "$RUN/api-key")" -H 'Content-Type: application/json' \
    -d "{\"idToken\":\"$identity\",\"audience\":\"$3\",\"tenantId\":\"$1\"}" | json_field accessToken
}

access_token() { cached "access-$1-$3.token" exchange "$@"; } # access_token <tenant> <email> <audience>

# api_key gives Sous a Tikti API key of a tenant: a service client that accepts
# client_credentials, named after the audience of its tokens, and a key for it.
api_key() { # api_key <tenant> <email> <audience> <scopes> <file>
  local file="$RUN/$5"
  [ -s "$file" ] && return
  bootstrap "$1" "$2" tikti "code-admin:identity:write,$SCOPES"
  local admin base="$TIKTI_URL/v1/admin/tenants/$1"
  admin="$(access_token "$1" "$2" tikti)"
  local auth=(-H "X-API-Key: $(cat "$RUN/api-key")" -H "Authorization: Bearer $admin" -H 'Content-Type: application/json')
  local code
  code="$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$base/clients" "${auth[@]}" \
    -d "{\"clientId\":\"$3\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"client_credentials\"],\"defaultScopes\":$4}")"
  [ "$code" = 201 ] || [ "$code" = 409 ] || die "could not create the $3 client of $1 (HTTP $code)"
  (umask 077; curl -fsS -X POST "$base/api-keys" "${auth[@]}" \
    -d "{\"name\":\"sous\",\"audience\":\"$3\",\"scopes\":$4,\"ttlDays\":365}" | json_field credential > "$file")
  [ -s "$file" ] || { rm -f "$file"; die "Tikti did not return an API key for $1"; }
}

start_redis() {
  alive redis && return
  free_port "$REDIS_PORT" redis
  mkdir -p "$RUN/redis"
  redis-server --port "$REDIS_PORT" --bind 127.0.0.1 --dir "$RUN/redis" --appendonly yes --save "" > "$RUN/redis.log" 2>&1 &
  echo $! > "$RUN/redis.pid"
  for _ in $(seq 1 50); do redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 && return; sleep 0.1; done
  die "redis did not start, see $RUN/redis.log"
}

start_tikti() {
  [ -s "$RUN/jwks.pem" ] || (umask 077; openssl genrsa -out "$RUN/jwks.pem" 2048 2>/dev/null)
  export REDIS_ADDR="127.0.0.1:$REDIS_PORT" ISSUER_BASE_URL="$TIKTI_URL" DEFAULT_AUDIENCE=tikti JWKS_KEY_ID=local-1
  export JWT_SECRET; JWT_SECRET="$(secret jwt-secret 32)"
  export API_KEY; API_KEY="$(secret api-key 24)"
  export JWKS_PRIVATE_KEY_FILE="$RUN/jwks.pem"
  alive tikti && return
  free_port "$TIKTI_PORT" tikti
  { sed "s/^port: .*/port: $TIKTI_PORT/" "$SRC/tikti/config/tikti.yaml"; printf 'iam:\n  apiKeys:\n    enabled: true\n'; } > "$RUN/tikti.yaml"
  "$BIN/tikti" -f "$RUN/tikti.yaml" > "$RUN/tikti.log" 2>&1 &
  echo $! > "$RUN/tikti.pid"
  wait_for tikti "$TIKTI_URL/readyz"
}

start_codeq() {
  alive codeq && return
  free_port "$CODEQ_PORT" codeq
  mkdir -p "$RUN/codeq"
  # codeQ trusts this Tikti for both roles. Tikti does not issue API-key
  # tokens for codeQ's worker audience, so producers act as workers on the
  # queues of their own tenant.
  cat > "$RUN/codeq.yaml" <<YAML
port: $CODEQ_PORT
env: prod
timezone: UTC
logLevel: warn
persistenceProvider: pebble
identityJwksUrl: $TIKTI_URL/v1/.well-known/jwks.json
identityIssuer: $TIKTI_URL
identityAudience: $CODEQ_AUDIENCE
workerJwksUrl: $TIKTI_URL/v1/.well-known/jwks.json
workerIssuer: $TIKTI_URL
workerAudience: codeq-worker
allowProducerAsWorker: true
YAML
  WEBHOOK_HMAC_SECRET="$(secret codeq-webhook 16)" PERSISTENCE_CONFIG="{\"path\":\"$RUN/codeq\",\"fsyncOnCommit\":true}" \
    CODEQ_CONFIG_PATH="$RUN/codeq.yaml" "$BIN/codeq" > "$RUN/codeq.log" 2>&1 &
  echo $! > "$RUN/codeq.pid"
  wait_for codeq "$CODEQ_URL/metrics"
}

start_cefasdb() {
  alive cefasdb && return
  free_port "$CEFASDB_PORT" cefasdb
  free_port "$CEFASDB_HTTP_PORT" cefasdb
  # A single node with -fsync is the topology in which CefasDB v0.9.4 kept
  # every write it acknowledged. The reaper removes expired rows.
  "$BIN/cefasdb" -data "$RUN/cefasdb" -fsync -grpc "$CEFASDB_ADDR" -http "127.0.0.1:$CEFASDB_HTTP_PORT" \
    -storage-ttl-reaper-enabled -storage-ttl-reaper-interval 5s -storage-ttl-reaper-batch-size 10000 \
    -identity-jwks-url "$TIKTI_URL/v1/.well-known/jwks.json" -identity-issuer "$TIKTI_URL" -identity-audience "$CEFASDB_AUDIENCE" \
    > "$RUN/cefasdb.log" 2>&1 &
  echo $! > "$RUN/cefasdb.pid"
  wait_for cefasdb "http://127.0.0.1:$CEFASDB_HTTP_PORT/readyz"
}

up() {
  need redis-server "Tikti stores its state in Redis"; need openssl "to create local secrets"
  need curl "to check readiness"; need python3 "to read JSON answers"
  mkdir -p "$RUN"
  build tikti "$TIKTI_REPO" "$TIKTI_REF" ./cmd/tikti=tikti ./cmd/tikti-bootstrap=tikti-bootstrap
  build codeq "$CODEQ_REPO" "$CODEQ_REF" ./cmd/server=codeq
  build cefasdb "$CEFASDB_REPO" "$CEFASDB_REF" ./cmd/cefasdb=cefasdb
  start_redis
  start_tikti
  api_key "$PLATFORM_TENANT" platform@example.com "$CEFASDB_AUDIENCE" "$CEFASDB_SCOPES" cefasdb.credential
  api_key "$PLATFORM_TENANT" platform@example.com "$CODEQ_AUDIENCE" "$CODEQ_SCOPES" "codeq-$PLATFORM_TENANT.credential"
  api_key "$TENANT" "$EMAIL" "$CODEQ_AUDIENCE" "$CODEQ_SCOPES" "codeq-$TENANT.credential"
  api_key "$OTHER_TENANT" other@example.com "$CODEQ_AUDIENCE" "$CODEQ_SCOPES" "codeq-$OTHER_TENANT.credential"
  bootstrap "$TENANT" "$EMAIL" "$AUDIENCE" "$SCOPES"
  start_cefasdb
  start_codeq
  echo "stack: Tikti $TIKTI_REF ready at $TIKTI_URL (tenant $TENANT, user $EMAIL, audience $AUDIENCE)"
  echo "stack: CefasDB $CEFASDB_REF ready at $CEFASDB_ADDR"
  echo "stack: codeQ $CODEQ_REF ready at $CODEQ_URL (platform tenant $PLATFORM_TENANT)"
}

# config writes config.example.yaml with the dev tenants' codeQ credentials
# in the in-memory secrets driver, which is what connects their queues.
config() {
  running
  (umask 077; python3 - "$ROOT/config.example.yaml" "$RUN" "$TENANT" "$OTHER_TENANT" <<'PY' > "$RUN/sous.yaml"
import sys
example, run, tenants = sys.argv[1], sys.argv[2], sys.argv[3:]
text = open(example).read().replace(".stack/run/", run + "/")
seed = "".join('\n        %s/codeq/credential: "%s"' % (t, open("%s/codeq-%s.credential" % (run, t)).read().strip()) for t in tenants)
assert "      seed: {}\n" in text, "config.example.yaml no longer has an empty seed"
sys.stdout.write(text.replace("      seed: {}\n", "      seed:" + seed + "\n"))
PY
  )
  echo "$RUN/sous.yaml"
}

running() { alive tikti && alive cefasdb && alive codeq || die "the stack is not running; run '$0 up' first"; }

print_env() {
  running
  local access identity
  access="$(access_token "$TENANT" "$EMAIL" "$AUDIENCE")"
  identity="$(identity_token "$EMAIL")"
  echo "SOUS_STACK_TIKTI_URL=$TIKTI_URL"
  echo "SOUS_STACK_CODEQ_URL=$CODEQ_URL"
  echo "SOUS_STACK_CEFASDB_ADDR=$CEFASDB_ADDR"
  echo "SOUS_STACK_CEFASDB_BIN=$BIN/cefasdb"
  echo "SOUS_STACK_CONFIG=$(config)"
  echo "SOUS_STACK_AUDIENCE=$AUDIENCE"
  echo "SOUS_STACK_TENANT=$TENANT"
  echo "SOUS_STACK_OTHER_TENANT=$OTHER_TENANT"
  echo "SOUS_STACK_ACCESS_TOKEN=$access"
  echo "SOUS_STACK_IDENTITY_TOKEN=$identity"
  echo "SOUS_STACK_CEFASDB_CREDENTIAL=$(cat "$RUN/cefasdb.credential")"
  echo "SOUS_STACK_PLATFORM_CREDENTIAL=$(cat "$RUN/codeq-$PLATFORM_TENANT.credential")"
  echo "SOUS_STACK_TENANT_CREDENTIAL=$(cat "$RUN/codeq-$TENANT.credential")"
  echo "SOUS_STACK_OTHER_CREDENTIAL=$(cat "$RUN/codeq-$OTHER_TENANT.credential")"
}

down() {
  for svc in codeq cefasdb tikti redis; do
    if alive "$svc"; then
      kill "$(cat "$RUN/$svc.pid")" 2>/dev/null || true
      # Wait for it to exit, or the next `up` can reach the old process.
      # codeQ gives its open long-polls 10 s.
      for _ in $(seq 1 200); do alive "$svc" || break; sleep 0.1; done
      if alive "$svc"; then kill -9 "$(cat "$RUN/$svc.pid")" 2>/dev/null || true; fi
    fi
    rm -f "$RUN/$svc.pid"
  done
  echo "stack: stopped"
}

case "${1:-}" in
  up) up ;;
  token) running; access_token "$TENANT" "$EMAIL" "$AUDIENCE" ;;
  config) config ;;
  env) print_env ;;
  down) down ;;
  *) die "usage: $0 up|token|config|env|down" ;;
esac
