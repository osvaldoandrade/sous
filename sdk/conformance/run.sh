#!/usr/bin/env bash
# Runs the conformance suite of the SDKs, as make test-conformance does: a
# Sous of its own on the running stack, with the configuration that
# `hack/stack/stack.sh env` names as SOUS_STACK_CONFORMANCE_CONFIG on ports of
# its own, and the runner of each SDK against it, one after the other: Go,
# then TypeScript, then Rust. The Sous stops when they end, whatever they did.
#
#   env $(hack/stack/stack.sh env | xargs) sdk/conformance/run.sh
#
# SOUS_CONFORMANCE_RUNNERS chooses the runners ("go typescript rust" when
# unset), SOUS_CONFORMANCE_RUN the scenarios, by a regular expression on their
# names, and CARGO the cargo of the Rust runner, such as "cargo +1.94.0". The
# exit status is 1 when a runner failed and 2 when the suite could not run.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

die() { echo "conformance: $*" >&2; exit 2; }

CONFIG="${SOUS_STACK_CONFORMANCE_CONFIG:-}"
[ -s "$CONFIG" ] || die "SOUS_STACK_CONFORMANCE_CONFIG names no configuration: run make stack-up, then make test-conformance"
read -ra RUNNERS <<< "${SOUS_CONFORMANCE_RUNNERS:-go typescript rust}"
read -ra CARGO_CMD <<< "${CARGO:-cargo}"
for runner in "${RUNNERS[@]}"; do
  case "$runner" in
    go) ;;
    typescript) [ -f sdk/typescript/package.json ] || die "there is no TypeScript SDK in sdk/typescript" ;;
    rust) [ -f sdk/rust/Cargo.toml ] || die "there is no Rust SDK in sdk/rust" ;;
    *) die "unknown runner $runner: the runners are go, typescript and rust" ;;
  esac
done

work="$(mktemp -d)"
pid=""
# stop ends the Sous, and shows the end of its log when the run failed.
stop() {
  local status=$?
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  if [ "$status" -ne 0 ] && [ -f "$work/cs-server.log" ]; then
    echo "conformance: the end of the log of the Sous under test:" >&2
    tail -n 60 "$work/cs-server.log" >&2
  fi
  rm -rf "$work"
  exit "$status"
}
trap stop EXIT
trap 'exit 130' INT TERM

# Ports of its own, so that it runs beside anything else on the stack.
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }
control="127.0.0.1:$(free_port)"
gateway="127.0.0.1:$(free_port)"
invoker="127.0.0.1:$(free_port)"
python3 - "$CONFIG" "$control" "$gateway" "$invoker" > "$work/config.yaml" <<'PY'
import sys
path, control, gateway, invoker = sys.argv[1:5]
text = open(path).read()
for port, addr in (("8080", control), ("8081", gateway), ("8082", invoker)):
    old = "addr: :%s\n" % port
    assert old in text, "the configuration has no service on port " + port
    text = text.replace(old, "addr: %s\n" % addr, 1)
sys.stdout.write(text)
PY

go build -o "$work/cs-server" ./cmd/cs-server
"$work/cs-server" --config "$work/config.yaml" > "$work/cs-server.log" 2>&1 &
pid=$!
for url in "http://$control/readyz" "http://$gateway/readyz"; do
  for _ in $(seq 1 300); do
    curl -fsS -o /dev/null "$url" 2>/dev/null && continue 2
    kill -0 "$pid" 2>/dev/null || die "the Sous under test stopped before it was ready"
    sleep 0.1
  done
  die "the Sous under test was not ready at $url after 30 s"
done

# The scenarios that queue work give it seconds. Its consumers take it once
# they are signed in, and Tikti, which signs in five accounts a minute from
# one address, may make them wait for the next minute.
for _ in $(seq 1 1500); do
  curl -fsS "http://$invoker/readyz" 2>/dev/null | grep -q '^queue consumers: signed in$' && break
  kill -0 "$pid" 2>/dev/null || die "the Sous under test stopped before its consumers were signed in"
  sleep 0.1
done
curl -fsS "http://$invoker/readyz" 2>/dev/null | grep -q '^queue consumers: signed in$' \
  || die "the consumers of the Sous under test were not signed in after 150 s"

export SOUS_CONFORMANCE_BASE_URL="http://$control"
export SOUS_CONFORMANCE_GATEWAY_URL="http://$gateway"
export SOUS_CONFORMANCE_SUITE="$ROOT/sdk/conformance/scenarios.json"
export SOUS_CONFORMANCE_FIXTURES="$ROOT/sdk/conformance/fixtures"

failed=()
for runner in "${RUNNERS[@]}"; do
  echo "conformance: the $runner runner" >&2
  case "$runner" in
    go) go run ./sdk/conformance/cmd/conformance || failed+=("$runner") ;;
    typescript)
      { npm --prefix sdk/typescript ci >&2 && npm --prefix sdk/typescript run --silent conformance; } || failed+=("$runner") ;;
    rust)
      "${CARGO_CMD[@]}" run --quiet --locked --manifest-path sdk/rust/Cargo.toml --example conformance || failed+=("$runner") ;;
  esac
done
if [ "${#failed[@]}" -gt 0 ]; then
  echo "conformance: the runners that failed: ${failed[*]}" >&2
  exit 1
fi
