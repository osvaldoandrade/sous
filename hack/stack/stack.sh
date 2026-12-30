#!/usr/bin/env bash
# Runs the real services Sous depends on as local processes, built from the
# releases pinned in versions.env. No container runtime is needed.
#
#   hack/stack/stack.sh up      build (first run), start and bootstrap
#   hack/stack/stack.sh token   print a Tikti access token of the dev user
#   hack/stack/stack.sh config  write a Sous configuration for this stack
#   hack/stack/stack.sh env     print the variables the stack tests and the SDK
#                               conformance runners read
#   hack/stack/stack.sh down    stop everything
#   hack/stack/stack.sh reset   stop everything and delete what it stored
#
# It runs Tikti (identity) with the Redis it stores its state in, CefasDB (the
# database) and codeQ (the queue). CefasDB and codeQ accept only tokens of this
# Tikti, as in a real installation.
#
# deploy/compose runs the same services, and Sous, as containers. It uses this
# script for what is the same in both: `prepare` writes the secrets and the
# configuration of Tikti and codeQ, `identities` creates the tenants, their
# API keys and the accounts of their consumers and writes the configuration
# of Sous, and `credential` prints the API key that `cs auth login` takes.
#
# The ports are those of SOUS_STACK_*_PORT, and the state is in
# SOUS_STACK_DIR: a second stack on the same machine takes others.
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
CODEQ_WORKER_PORT="${SOUS_STACK_CODEQ_WORKER_PORT:-18085}"
CODEQ_PRODUCER_PORT="${SOUS_STACK_CODEQ_PRODUCER_PORT:-18086}"
# Where the services are reached, and where they listen.
REDIS_ADDR="127.0.0.1:$REDIS_PORT"
TIKTI_URL="http://127.0.0.1:$TIKTI_PORT"; TIKTI_LISTEN="$TIKTI_PORT"
CODEQ_URL="http://127.0.0.1:$CODEQ_PORT"; CODEQ_LISTEN="$CODEQ_PORT"
# The gRPC streams of codeQ: where its consumers and its producers reach them,
# and where it listens for them.
CODEQ_WORKER_ADDR="127.0.0.1:$CODEQ_WORKER_PORT"; CODEQ_WORKER_LISTEN="$CODEQ_WORKER_ADDR"
CODEQ_PRODUCER_ADDR="127.0.0.1:$CODEQ_PRODUCER_PORT"; CODEQ_PRODUCER_LISTEN="$CODEQ_PRODUCER_ADDR"
CEFASDB_ADDR="127.0.0.1:$CEFASDB_PORT"
CEFASDB_READY="http://127.0.0.1:$CEFASDB_HTTP_PORT/readyz"
# ISSUER is the name Tikti gives itself in its tokens. Whoever checks a token
# compares it, and whoever logs in from outside reaches Tikti by it.
ISSUER="$TIKTI_URL"
TIKTI_CONFIG="$SRC/tikti/config/tikti.yaml"
WAIT_TRIES=100
MODE="${SOUS_STACK_MODE:-processes}"
if [ "$MODE" = compose ]; then
  # Inside the Compose network each service has its name and its own ports.
  # Tikti keeps the name it has on the host, where its port is published.
  RUN=/stack; BIN=/usr/local/bin
  REDIS_ADDR=redis:6379
  TIKTI_URL=http://tikti:8080; TIKTI_LISTEN=8080
  CODEQ_URL=http://codeq:8080; CODEQ_LISTEN=8080
  CODEQ_WORKER_ADDR=codeq:9091; CODEQ_WORKER_LISTEN=:9091
  CODEQ_PRODUCER_ADDR=codeq:9092; CODEQ_PRODUCER_LISTEN=:9092
  CEFASDB_ADDR=cefasdb:9090
  CEFASDB_READY=http://cefasdb:8080/readyz
  TIKTI_CONFIG=/etc/sous-stack/tikti.yaml
  WAIT_TRIES=1200
fi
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
SCOPES="$SCOPES,cs:function:alias:delete"
SCOPES="$SCOPES,cs:function:invoke:api,cs:function:invoke:http,cs:activation:read,cs:audit:read,cs:egress:policy:read,cs:egress:policy:write"
SCOPES="$SCOPES,cs:schedule:create,cs:schedule:read,cs:schedule:delete,cs:subscription:create,cs:subscription:read,cs:subscription:delete"
SCOPES="$SCOPES,cs:subscription:update,cs:schedule:update"
SCOPES="$SCOPES,cs:cadence:worker:create,cs:cadence:worker:read,cs:cadence:worker:update,cs:cadence:worker:delete,cs:tenant:signing-key:read"
# The "sous" client serves the two ways to a token: the dev user exchanges a
# sign-in for one, and `cs auth login` exchanges an API key for one.
SOUS_SCOPES="[\"${SCOPES//,/\",\"}\"]"
SOUS_GRANTS='["client_credentials","token_exchange"]'
# The SDK conformance suite (sdk/conformance) acts as two more principals.
# "reader" is a key of $TENANT that may only read functions, so that the SDKs
# meet a 403 for a scope the token lacks. "throttled" is a key of a tenant of
# its own, whose :invoke rate the suite's rate-limit scenario uses up: Sous
# keeps a bucket per tenant, so the 429 it causes reaches no other scenario.
READER_SCOPES='["cs:function:read"]'
THROTTLED_TENANT="throttled-dev"
# "admin" is a key of a third tenant, for the scenarios that change what
# belongs to a tenant as a whole: its egress policy and its signing keys. Its
# client and key have every scope of the dev tenant and the two it lacks, to
# rotate and revoke signing keys.
ADMIN_TENANT="admin-dev"
ADMIN_SCOPES="[\"${SCOPES//,/\",\"}\",\"cs:tenant:signing-key:rotate\",\"cs:tenant:signing-key:revoke\"]"
# The request rate per tenant of the Sous the suite runs against
# (cs_http_gateway.rate_limits.tenant_rps, which the control plane applies to
# :invoke too): crossed in a few calls by the rate-limit scenario, and far
# above what the other scenarios send. The stack tests keep the default.
CONFORMANCE_TENANT_RPS=20
# Sous reaches codeQ with two kinds of token, because Tikti has two ways to a
# token and codeQ asks different things of them.
#
# It creates tasks and keeps schedules with the token of an API key, of the
# audience of codeQ's producers. Creating a task takes no scope, and Tikti
# issues no token without one: a tenant's key has the scope that reads the
# queues of its tenant. The key of the installation has the scope of the
# schedules, which Sous keeps for all tenants on its own queues, and no other
# administrative one.
CODEQ_SCOPES='["codeq:queues:read"]'
CODEQ_PLATFORM_SCOPES='["codeq:schedules:manage"]'
# A second key of the platform's tenant has codeq:admin: it is the key of an
# operator, who may requeue a dead letter. The stack tests use it for that.
# The client allows what either key has.
CODEQ_ADMIN_SCOPES='["codeq:admin"]'
CODEQ_PLATFORM_CLIENT_SCOPES='["codeq:schedules:manage","codeq:admin"]'
# It works on tasks with a token of the audience of codeQ's workers, which
# lists the commands it may claim (the claim eventTypes). Tikti writes that
# claim only into the token it exchanges for the sign-in of an account, so
# every tenant that has queues has a client of that audience, with what a
# consumer does: it claims tasks, renews their leases, answers them and gives
# them back, which codeq:nack opens with a delivery that counts (nack) and
# with one that does not (defer).
CODEQ_WORKER_AUDIENCE="codeq-worker"
CODEQ_WORKER_SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:result"]'
# The largest body codeQ takes for a task, which it bounds at 1 MiB unless it
# is told otherwise: the 32 MiB the control plane reads of a request, whose
# event becomes the task of an asynchronous invocation, and one more for what
# Sous writes around it.
CODEQ_MAX_BODY_BYTES=34603008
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
  for _ in $(seq 1 "$WAIT_TRIES"); do curl -fsS -o /dev/null "$2" 2>/dev/null && return; sleep 0.1; done
  die "$1 did not become ready at $2"
}

build() { # build <name> <repo> <ref> <package>...: clone and build a pinned release once
  local name="$1" repo="$2" ref="$3"; shift 3
  [ -x "$BIN/$name" ] && [ "$(cat "$BIN/$name.ref" 2>/dev/null)" = "$ref" ] && return
  need git "to fetch $name"; need go "to build $name"
  echo "stack: building $name $ref"
  rm -rf "${SRC:?}/$name"; mkdir -p "$SRC" "$BIN"
  # A ref is a tag or a whole commit: a fetch takes either, a clone only a tag.
  git init -q "$SRC/$name"
  git -C "$SRC/$name" fetch -q --depth 1 "$repo" "$ref"
  git -C "$SRC/$name" -c advice.detachedHead=false checkout -q FETCH_HEAD
  local commit; commit="$(git -C "$SRC/$name" rev-parse HEAD)"
  # codeQ answers GET /version with what it was built from.
  (cd "$SRC/$name" && for pkg in "$@"; do
    GOFLAGS=-mod=mod go build -ldflags "-X main.version=$ref -X main.commit=$commit" -o "$BIN/${pkg##*=}" "${pkg%%=*}"
  done)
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

# api_key creates a Tikti API key of a tenant: a service client named after the
# audience of its tokens, which accepts the grants given (client_credentials
# when none is), and a key for it. The client is created here and not by
# tikti-bootstrap, whose clients do not accept API keys. The key has the
# scopes of the client, or the fewer key-scopes given: Tikti caps the scopes of
# a key at those of its client, which it keeps as it was first created.
api_key() { # api_key <tenant> <email> <audience> <scopes> <file> [grants] [key-scopes]
  local file="$RUN/$5" grants="${6:-[\"client_credentials\"]}" key_scopes="${7:-$4}"
  # A key keeps the scopes it was issued with, so one issued before this
  # script granted more is replaced: the scopes of each key are kept beside
  # it to tell. Tikti refuses a key scopes its client was not created with,
  # and has no way to change a client: a stack older than the scopes stops
  # below and asks to be reset, rather than running with a key that lacks
  # them.
  [ -s "$file" ] && [ "$(cat "$file.scopes" 2>/dev/null)" = "$key_scopes" ] && return
  bootstrap "$1" "$2" tikti "code-admin:identity:write,$SCOPES"
  local admin base="$TIKTI_URL/v1/admin/tenants/$1"
  admin="$(access_token "$1" "$2" tikti)"
  local auth=(-H "X-API-Key: $(cat "$RUN/api-key")" -H "Authorization: Bearer $admin" -H 'Content-Type: application/json')
  local code
  code="$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$base/clients" "${auth[@]}" \
    -d "{\"clientId\":\"$3\",\"type\":\"SERVICE\",\"allowedGrantTypes\":$grants,\"defaultScopes\":$4}")"
  [ "$code" = 201 ] || [ "$code" = 409 ] || die "could not create the $3 client of $1 (HTTP $code)"
  local answer; answer="$(mktemp "$RUN/key.XXXXXX")"
  code="$(curl -sS -o "$answer" -w '%{http_code}' -X POST "$base/api-keys" "${auth[@]}" \
    -d "{\"name\":\"sous\",\"audience\":\"$3\",\"scopes\":$key_scopes,\"ttlDays\":365}")"
  if [ "$code" != 201 ]; then
    rm -f "$answer"
    # Tikti has no way to change a client, so one that an older version of
    # this script created through tikti-bootstrap stays without API keys.
    die "Tikti gave no API key for the $3 client of $1 (HTTP $code); if this stack was created by an older version, run '$0 reset' and then '$0 up'"
  fi
  (umask 077; json_field credential < "$answer" > "$file"); rm -f "$answer"
  [ -s "$file" ] || { rm -f "$file"; die "Tikti did not return an API key for $1"; }
  (umask 077; printf '%s' "$key_scopes" > "$file.scopes")
}

# worker_account gives the consumers of a tenant what they sign in with: a
# client of the audience of codeQ's workers in the tenant, which the exchange
# of a sign-in asks for, and the account, as address:password, in a file. The
# account is the user of the tenant that this stack has, with its password.
worker_account() { # worker_account <tenant> <email>
  local file="$RUN/codeq-$1.worker"
  [ -s "$file" ] && return
  bootstrap "$1" "$2" tikti "code-admin:identity:write,$SCOPES"
  local admin code
  admin="$(access_token "$1" "$2" tikti)"
  code="$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$TIKTI_URL/v1/admin/tenants/$1/clients" \
    -H "X-API-Key: $(cat "$RUN/api-key")" -H "Authorization: Bearer $admin" -H 'Content-Type: application/json' \
    -d "{\"clientId\":\"$CODEQ_WORKER_AUDIENCE\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"token_exchange\"],\"defaultScopes\":$CODEQ_WORKER_SCOPES}")"
  [ "$code" = 201 ] || [ "$code" = 409 ] || die "could not create the $CODEQ_WORKER_AUDIENCE client of $1 (HTTP $code)"
  (umask 077; printf '%s:%s' "$2" "$(cat "$RUN/dev-password")" > "$file")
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

# tikti_env is what Tikti and tikti-bootstrap read from the environment.
tikti_env() {
  [ -s "$RUN/jwks.pem" ] || (umask 077; openssl genrsa -out "$RUN/jwks.pem" 2048 2>/dev/null)
  export REDIS_ADDR ISSUER_BASE_URL="$ISSUER" DEFAULT_AUDIENCE=tikti JWKS_KEY_ID=local-1
  export JWT_SECRET; JWT_SECRET="$(secret jwt-secret 32)"
  export API_KEY; API_KEY="$(secret api-key 24)"
  export JWKS_PRIVATE_KEY_FILE="$RUN/jwks.pem"
}

tikti_files() {
  tikti_env
  # The stack tests start many processes at once that each exchange the same
  # API key for a token, more than Tikti's default of 60 a minute per key; a
  # process of Sous keeps its token, so a deployment never needs this.
  { sed "s/^port: .*/port: $TIKTI_LISTEN/" "$TIKTI_CONFIG"; printf 'iam:\n  apiKeys:\n    enabled: true\n    rateLimit:\n      requests: 600\n      windowSeconds: 60\n'; } > "$RUN/tikti.yaml"
}

# codeQ trusts this Tikti for both roles: the tokens of the audience of its
# producers create tasks, and those of the audience of its workers work on
# the commands they list. It opens both gRPC streams.
codeq_files() {
  (umask 077; cat > "$RUN/codeq.yaml" <<YAML
port: $CODEQ_LISTEN
env: prod
timezone: UTC
logLevel: warn
persistenceProvider: pebble
identityJwksUrl: $TIKTI_URL/v1/.well-known/jwks.json
identityIssuer: $ISSUER
identityAudience: $CODEQ_AUDIENCE
workerJwksUrl: $TIKTI_URL/v1/.well-known/jwks.json
workerIssuer: $ISSUER
workerAudience: $CODEQ_WORKER_AUDIENCE
workerStreamAddr: "$CODEQ_WORKER_LISTEN"
producerStreamAddr: "$CODEQ_PRODUCER_LISTEN"
webhookHmacSecret: "$(secret codeq-webhook 16)"
limits:
  maxBodyBytes: $CODEQ_MAX_BODY_BYTES
YAML
  )
}

start_tikti() {
  tikti_files
  alive tikti && return
  free_port "$TIKTI_PORT" tikti
  "$BIN/tikti" -f "$RUN/tikti.yaml" > "$RUN/tikti.log" 2>&1 &
  echo $! > "$RUN/tikti.pid"
  wait_for tikti "$TIKTI_URL/readyz"
}

start_codeq() {
  alive codeq && return
  free_port "$CODEQ_PORT" codeq
  free_port "$CODEQ_WORKER_PORT" codeq
  free_port "$CODEQ_PRODUCER_PORT" codeq
  mkdir -p "$RUN/codeq"
  codeq_files
  PERSISTENCE_CONFIG="{\"path\":\"$RUN/codeq\",\"fsyncOnCommit\":true}" \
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
    -identity-jwks-url "$TIKTI_URL/v1/.well-known/jwks.json" -identity-issuer "$ISSUER" -identity-audience "$CEFASDB_AUDIENCE" \
    > "$RUN/cefasdb.log" 2>&1 &
  echo $! > "$RUN/cefasdb.pid"
  wait_for cefasdb "$CEFASDB_READY"
}

# identities creates what the services need in Tikti: the tenant reserved for
# Sous with its keys for CefasDB and codeQ, and the development tenants with
# their keys for codeQ and, for the first, the key that logs the CLI in. Each
# of the three has the account of its consumers too.
identities() {
  api_key "$PLATFORM_TENANT" platform@example.com "$CEFASDB_AUDIENCE" "$CEFASDB_SCOPES" cefasdb.credential
  api_key "$PLATFORM_TENANT" platform@example.com "$CODEQ_AUDIENCE" "$CODEQ_PLATFORM_CLIENT_SCOPES" "codeq-$PLATFORM_TENANT.credential" "" "$CODEQ_PLATFORM_SCOPES"
  api_key "$TENANT" "$EMAIL" "$CODEQ_AUDIENCE" "$CODEQ_SCOPES" "codeq-$TENANT.credential"
  api_key "$OTHER_TENANT" other@example.com "$CODEQ_AUDIENCE" "$CODEQ_SCOPES" "codeq-$OTHER_TENANT.credential"
  api_key "$TENANT" "$EMAIL" "$AUDIENCE" "$SOUS_SCOPES" "sous-$TENANT.credential" "$SOUS_GRANTS"
  worker_account "$PLATFORM_TENANT" platform@example.com
  worker_account "$TENANT" "$EMAIL"
  worker_account "$OTHER_TENANT" other@example.com
}

# conformance_identities creates the keys of the principals "reader",
# "throttled" and "admin" of the SDK conformance suite. It runs after identities, which
# creates the "sous" client of $TENANT with every scope, the cap of the reader's
# key. The Compose stack does not run the suite and goes without them.
conformance_identities() {
  api_key "$TENANT" "$EMAIL" "$AUDIENCE" "$SOUS_SCOPES" "sous-$TENANT-reader.credential" "$SOUS_GRANTS" "$READER_SCOPES"
  api_key "$THROTTLED_TENANT" throttled@example.com "$AUDIENCE" "$SOUS_SCOPES" "sous-$THROTTLED_TENANT.credential" "$SOUS_GRANTS"
  api_key "$ADMIN_TENANT" admin@example.com "$AUDIENCE" "$ADMIN_SCOPES" "sous-$ADMIN_TENANT.credential" "$SOUS_GRANTS"
}

# admin_identities creates the key of the platform's tenant that has
# codeq:admin. It runs after identities, which creates the client. The Compose
# stack runs no test that needs it and goes without.
admin_identities() {
  api_key "$PLATFORM_TENANT" platform@example.com "$CODEQ_AUDIENCE" "$CODEQ_PLATFORM_CLIENT_SCOPES" "codeq-$PLATFORM_TENANT-admin.credential" "" "$CODEQ_ADMIN_SCOPES"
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
  identities
  admin_identities
  conformance_identities
  start_cefasdb
  start_codeq
  echo "stack: Tikti $TIKTI_REF ready at $TIKTI_URL (tenant $TENANT, user $EMAIL, audience $AUDIENCE)"
  echo "stack: CefasDB $CEFASDB_REF ready at $CEFASDB_ADDR"
  echo "stack: codeQ $CODEQ_REF ready at $CODEQ_URL (platform tenant $PLATFORM_TENANT)"
  echo "stack: API key of $TENANT for 'cs auth login --credential-file' in $RUN/sous-$TENANT.credential"
}

# config writes config.example.yaml for this stack: the addresses of its
# services, and the dev tenants' codeQ credentials in the in-memory secrets
# driver, which is what connects their queues.
config() {
  running
  write_config sous.yaml ""
}

# conformance_config writes the configuration of the Sous that the SDK
# conformance suite runs against: that of config, with the request rate per
# tenant at CONFORMANCE_TENANT_RPS.
conformance_config() {
  running
  write_config sous-conformance.yaml "$CONFORMANCE_TENANT_RPS"
}

write_config() { # write_config <file> <tenant-rps, or empty for the example's>: prints the path
  (umask 077; python3 - "$ROOT/config.example.yaml" "$RUN" "$ISSUER" "$TIKTI_URL" "$CEFASDB_ADDR" "$CODEQ_URL" "$2" "$ADMIN_TENANT" \
    "$CODEQ_WORKER_ADDR" "$CODEQ_PRODUCER_ADDR" "$TENANT" "$OTHER_TENANT" <<'PY' > "$RUN/$1"
import sys
example, run, issuer, tikti, cefasdb, codeq, tenant_rps, admin_tenant, worker_stream, producer_stream = sys.argv[1:11]
tenants = sys.argv[11:]
text = open(example).read()

def swap(old, new):
    global text
    assert old in text, "config.example.yaml no longer has: " + old.strip()
    text = text.replace(old, new)

# Where Sous reaches Tikti by another address than the one in the tokens, it
# is told both.
jwks = token = accounts = ""
if tikti != issuer:
    jwks = "      jwks_url: %s/v1/.well-known/jwks.json\n" % tikti
    token = "      token_url: %s/v1/oauth2/token\n" % tikti
    accounts = "        accounts_url: %s/v1/accounts\n" % tikti
swap(".stack/run/", run + "/")
swap("      issuer_url: http://127.0.0.1:18081\n", "      issuer_url: %s\n%s" % (issuer, jwks))
swap("      addr: 127.0.0.1:18083\n", "      addr: %s\n%s" % (cefasdb, token))
swap("      base_url: http://127.0.0.1:18082\n", "      base_url: %s\n%s" % (codeq, token))
swap("      worker_stream_addr: 127.0.0.1:18085\n", "      worker_stream_addr: %s\n" % worker_stream)
swap("      producer_stream_addr: 127.0.0.1:18086\n", "      producer_stream_addr: %s\n" % producer_stream)
swap("      worker:\n", "      worker:\n" + accounts)
# The credentials of the tenants for codeQ: the API key that publishes to
# their topics, and the account whose sign-in consumes them.
secret = lambda t, kind: open("%s/codeq-%s.%s" % (run, t, kind)).read().strip()
seed = "".join('\n        %s/codeq/credential: "%s"\n        %s/codeq/worker: "%s"' % (t, secret(t, "credential"), t, secret(t, "worker")) for t in tenants)
swap("      seed: {}\n", "      seed:" + seed + "\n")
if tenant_rps:
    swap("    tenant_rps: 200\n", "    tenant_rps: %s\n" % tenant_rps)
# The Cadence domains of the tenants: the domain make cadence-up registers
# (sous-test) is the tenant's that runs functions, and the admin tenant has one
# of its own, so that the tests can prove a tenant cannot use another's.
swap("cs_cadence_poller:\n", "cs_cadence_poller:\n  tenant_domains:\n    %s: [sous-test]\n    %s: [sous-admin-test]\n" % (tenants[0], admin_tenant))
sys.stdout.write(text)
PY
  )
  echo "$RUN/$1"
}

running() {
  if [ "$MODE" = compose ]; then
    curl -fsS -o /dev/null "$TIKTI_URL/readyz" 2>/dev/null || die "Tikti does not answer at $TIKTI_URL"
    return
  fi
  alive tikti && alive cefasdb && alive codeq || die "the stack is not running; run '$0 up' first"
}

# prepare and compose_identities are the two steps deploy/compose runs in a
# container: one before Tikti and codeQ start, one after.
prepare() {
  mkdir -p "$RUN"
  tikti_files
  codeq_files
  # The Tikti container reads its environment from this file.
  (umask 077; for name in REDIS_ADDR ISSUER_BASE_URL DEFAULT_AUDIENCE JWKS_KEY_ID JWT_SECRET API_KEY JWKS_PRIVATE_KEY_FILE; do
    printf "export %s='%s'\n" "$name" "${!name}"
  done > "$RUN/tikti.env")
  echo "stack: wrote the secrets and the configuration of Tikti and codeQ"
}

compose_identities() {
  wait_for tikti "$TIKTI_URL/readyz"
  tikti_env
  identities
  config > /dev/null
  # Sous starts after this step, so its services find the database and the queue.
  wait_for cefasdb "$CEFASDB_READY"
  wait_for codeq "$CODEQ_URL/metrics"
  echo "stack: tenant $TENANT, user $EMAIL, audience $AUDIENCE; Tikti is $ISSUER on the host"
}

print_env() {
  [ "$MODE" = compose ] && die "env describes the process stack, for its tests"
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
  echo "SOUS_STACK_LOGIN_CREDENTIAL=$(cat "$RUN/sous-$TENANT.credential")"
  echo "SOUS_STACK_CEFASDB_CREDENTIAL=$(cat "$RUN/cefasdb.credential")"
  echo "SOUS_STACK_PLATFORM_CREDENTIAL=$(cat "$RUN/codeq-$PLATFORM_TENANT.credential")"
  # The key with codeq:admin exists once 'up' has run with this version of
  # the script.
  if [ -s "$RUN/codeq-$PLATFORM_TENANT-admin.credential" ]; then
    echo "SOUS_STACK_PLATFORM_ADMIN_CREDENTIAL=$(cat "$RUN/codeq-$PLATFORM_TENANT-admin.credential")"
  fi
  echo "SOUS_STACK_TENANT_CREDENTIAL=$(cat "$RUN/codeq-$TENANT.credential")"
  echo "SOUS_STACK_OTHER_CREDENTIAL=$(cat "$RUN/codeq-$OTHER_TENANT.credential")"
  echo "SOUS_STACK_CODEQ_WORKER_ADDR=$CODEQ_WORKER_ADDR"
  echo "SOUS_STACK_CODEQ_PRODUCER_ADDR=$CODEQ_PRODUCER_ADDR"
  # What the runners of the SDK conformance suite read. Its keys exist once
  # 'up' has run with this version of the script; the stack tests go without.
  echo "SOUS_STACK_CONFORMANCE_CONFIG=$(conformance_config)"
  echo "SOUS_STACK_THROTTLED_TENANT=$THROTTLED_TENANT"
  echo "SOUS_STACK_ADMIN_TENANT=$ADMIN_TENANT"
  if [ -s "$RUN/sous-$TENANT-reader.credential" ]; then
    echo "SOUS_STACK_READER_CREDENTIAL=$(cat "$RUN/sous-$TENANT-reader.credential")"
  fi
  if [ -s "$RUN/sous-$THROTTLED_TENANT.credential" ]; then
    echo "SOUS_STACK_THROTTLED_CREDENTIAL=$(cat "$RUN/sous-$THROTTLED_TENANT.credential")"
  fi
  if [ -s "$RUN/sous-$ADMIN_TENANT.credential" ]; then
    echo "SOUS_STACK_ADMIN_CREDENTIAL=$(cat "$RUN/sous-$ADMIN_TENANT.credential")"
  fi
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

# reset deletes the state of the services: identities, keys, queues and the
# database. The builds are kept.
reset() {
  down
  rm -rf "${RUN:?}"
  echo "stack: deleted $RUN"
}

case "${1:-}" in
  up) up ;;
  token) running; access_token "$TENANT" "$EMAIL" "$AUDIENCE" ;;
  credential) running; cat "$RUN/sous-$TENANT.credential" ;;
  config) config ;;
  env) print_env ;;
  down) down ;;
  reset) reset ;;
  prepare) prepare ;;
  identities) compose_identities ;;
  *) die "usage: $0 up|token|credential|config|env|down|reset" ;;
esac
