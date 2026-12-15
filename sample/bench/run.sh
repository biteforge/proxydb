#!/usr/bin/env bash
# Runs proxydb-bench against an image held to a memory and CPU limit, and
# reports the container's peak memory, whether it was OOM-killed, and what
# /metrics said at the end (docs/bench.md, docs/plan/lean-runtime.md L0).
#
#   sample/bench/run.sh <image> [--memory 128m] [--cpus 0.5] [--env K=V]... -- <proxydb-bench flags>
#
# Everything (certificates, tenant files) lives in a fresh temporary
# directory, removed afterwards: it never touches ./data or the stack.
set -euo pipefail

image=${1:?usage: run.sh <image> [--memory M] [--cpus C] [--env K=V]... -- <bench flags>}
shift
memory=128m
cpus=0.5
envs=()
while [[ $# -gt 0 && $1 != -- ]]; do
  case $1 in
    --memory) memory=$2; shift 2 ;;
    --cpus) cpus=$2; shift 2 ;;
    --env) envs+=(-e "$2"); shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
[[ ${1:-} == -- ]] && shift

here=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/proxydb-bench.XXXXXX")
name="proxydb-bench-$$"
rpc_port=${BENCH_RPC_PORT:-18443}
metrics_port=${BENCH_METRICS_PORT:-19090}
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  [[ -n ${sampler:-} ]] && kill "$sampler" 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

# One CA, a server certificate for localhost, a client certificate.
mkdir -p "$work/certs" "$work/data"
chmod 777 "$work/data"
cd "$work/certs"
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 2 -subj /CN=bench-ca 2>/dev/null
for who in server client; do
  openssl req -newkey rsa:2048 -nodes -keyout $who.key -out $who.csr -subj /CN=$who 2>/dev/null
  if [[ $who == server ]]; then
    printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n' > ext
  else
    printf 'extendedKeyUsage=clientAuth\n' > ext
  fi
  openssl x509 -req -in $who.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out $who.pem -days 2 -extfile ext 2>/dev/null
done
chmod 644 ./*
cd "$here"

docker run -d --name "$name" --memory "$memory" --memory-swap "$memory" --cpus "$cpus" \
  -p "127.0.0.1:$rpc_port:8443" -p "127.0.0.1:$metrics_port:9090" \
  -v "$work/certs:/app/certs:ro" -v "$work/data:/app/data" \
  -e PROXYDB_TLS_CERT=/app/certs/server.pem -e PROXYDB_TLS_KEY=/app/certs/server.key \
  -e PROXYDB_TLS_CLIENT_CA=/app/certs/ca.pem -e RUST_LOG=warn \
  "${envs[@]+"${envs[@]}"}" "$image" >/dev/null
for _ in $(seq 1 50); do
  curl -sf "http://127.0.0.1:$metrics_port/readyz" >/dev/null && break
  sleep 0.2
done

# Peak memory as docker stats reports it, sampled every half second.
: > "$work/mem"
( while docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null | grep -q true; do
    docker stats --no-stream --format '{{.MemUsage}}' "$name" 2>/dev/null | awk '{print $1}' >> "$work/mem"
    sleep 0.5
  done ) &
sampler=$!

echo "== $image  memory=$memory cpus=$cpus ${envs[*]-}"
PROXYDB_TLS_CLIENT_CERT=$work/certs/client.pem PROXYDB_TLS_CLIENT_KEY=$work/certs/client.key \
PROXYDB_TLS_SERVER_CA=$work/certs/ca.pem PROXYDB_TLS_SERVER_NAME=localhost \
  "${BENCH_BIN:-$here/target/release/proxydb-bench}" --addr "127.0.0.1:$rpc_port" "$@" || echo "bench exited with $?"

metrics=$(curl -sf "http://127.0.0.1:$metrics_port/metrics" || true)
{ kill "$sampler" && wait "$sampler"; } 2>/dev/null || true
sampler=
peak=$(python3 - "$work/mem" <<'EOF'
import re, sys
units = {"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "kB": 1e3, "MB": 1e6, "GB": 1e9}
best = 0
for line in open(sys.argv[1]):
    m = re.match(r"([\d.]+)([A-Za-z]+)", line.strip())
    if m:
        best = max(best, float(m.group(1)) * units.get(m.group(2), 1))
print(f"{best / (1 << 20):.1f} MiB")
EOF
)
echo "container: peak memory $peak, OOM-killed $(docker inspect -f '{{.State.OOMKilled}}' "$name"), running $(docker inspect -f '{{.State.Running}}' "$name"), restarts $(docker inspect -f '{{.RestartCount}}' "$name")"
echo "$metrics" | grep -E '^(process_resident_memory_bytes|proxydb_sqlite_memory(_highwater)?_bytes|proxydb_cached_connections) ' | sed 's/^/metrics: /' || true
