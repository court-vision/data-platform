#!/bin/bash
set -e

# Private server: full app on Railway's internal IPv6 network only.
# Gofer and backend reach this via *.railway.internal hostnames.
PRIVATE_PORT="${PRIVATE_PORT:-8001}"

# Public server: dashboard only on all IPv4 interfaces.
# Railway routes the public domain (data.courtvision.dev) to this port.
PUBLIC_PORT="${PORT:-8080}"

cleanup() {
    kill "$PRIVATE_PID" "$PUBLIC_PID" 2>/dev/null || true
    wait
}
trap cleanup EXIT SIGTERM SIGINT

# Idle connections stay open longer than its callers keep them (Go: 90 s), so the caller is the one
# to close. uvicorn's own 5 s is the clock's tick: a tick's request met the connection closing.
echo "Starting private server on ::${PRIVATE_PORT}"
uvicorn main:app --host :: --port "$PRIVATE_PORT" --no-access-log --timeout-keep-alive 120 &
PRIVATE_PID=$!

echo "Starting public server on 0.0.0.0:${PUBLIC_PORT}"
uvicorn main_public:app --host 0.0.0.0 --port "$PUBLIC_PORT" --no-access-log &
PUBLIC_PID=$!

# Block until either process exits, then cleanup kills the other. -n: without it bash waits for both, and the
# container stays up with no pipelines when the private one dies. Railway starts the container again after a failure,
# so one that stopped by itself is that, whatever it said.
wait -n "$PRIVATE_PID" "$PUBLIC_PID"
exit 1
