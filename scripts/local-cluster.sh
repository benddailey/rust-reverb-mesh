#!/usr/bin/env bash
# Runs three reverb-mesh servers on 127.0.0.1:8080-8082, linked through REVERB_SCALING, and
# HAProxy on :8000 in front of them when `haproxy` is installed. Ctrl+C stops everything.
#
#   scripts/local-cluster.sh            # builds the example app in debug mode
#   PROFILE=release scripts/local-cluster.sh
#   BASE_PORT=18080 scripts/local-cluster.sh   # servers on 18080-18082 instead; no HAProxy
set -euo pipefail

cd "$(dirname "$0")/.."
profile="${PROFILE:-debug}"
if [ "$profile" = release ]; then
    cargo build --release --example app
else
    cargo build --example app
fi
app="target/$profile/examples/app"

export APP_KEY="${APP_KEY:-base64:bG9jYWwtY2x1c3Rlci1rZXktMzItYnl0ZXMtbG9uZyE=}"
export REVERB_APP_ID="${REVERB_APP_ID:-local}"
export REVERB_APP_KEY="${REVERB_APP_KEY:-local-key}"
export REVERB_APP_SECRET="${REVERB_APP_SECRET:-local-secret}"
base="${BASE_PORT:-8080}"
ports=("$base" "$((base + 1))" "$((base + 2))")
export REVERB_SCALING="127.0.0.1:${ports[0]},127.0.0.1:${ports[1]},127.0.0.1:${ports[2]}"

pids=()
cleanup() {
    trap - INT TERM EXIT
    # SIGINT is Ctrl+C: servers stop cleanly (drain, Bye, close).
    for pid in "${pids[@]}"; do kill -INT "$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

for port in "${ports[@]}"; do
    "$app" reverb:start --host 127.0.0.1 --port "$port" > >(sed -u "s/^/[$port] /") 2>&1 &
    pids+=("$!")
done

# docs/haproxy.cfg names ports 8080-8082, so HAProxy only runs for the default ports.
if [ "$base" = 8080 ] && command -v haproxy >/dev/null 2>&1; then
    haproxy -f docs/haproxy.cfg &
    pids+=("$!")
    echo "HAProxy on http://127.0.0.1:8000 (ws://127.0.0.1:8000/app/$REVERB_APP_KEY); servers on 8080, 8081, 8082."
else
    echo "Not starting HAProxy (not installed, or BASE_PORT is not 8080); connect to the servers directly:"
    for port in "${ports[@]}"; do echo "  ws://127.0.0.1:$port/app/$REVERB_APP_KEY"; done
fi
echo "App ID $REVERB_APP_ID, secret $REVERB_APP_SECRET. Ctrl+C to stop."

echo "Server process IDs: ${pids[*]} (stop one with kill -INT <pid> to try a rolling restart)."

# Waits for every child; Ctrl+C or SIGTERM runs `cleanup`.
wait || true
