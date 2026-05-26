#!/usr/bin/env bash
# e2e.sh — build the broker and run wire-protocol end-to-end tests.
#
# Usage:
#   ./scripts/e2e.sh
#   ./scripts/e2e.sh --broker localhost:9092   (if broker already running)
#
# No official Kafka CLI tools required.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA_DIR="$(mktemp -d)"
BROKER_PID=""
BROKER="${1:-}"  # pass --broker host:port to test against an already-running broker

cleanup() {
  if [ -n "$BROKER_PID" ]; then
    kill "$BROKER_PID" 2>/dev/null || true
    wait "$BROKER_PID" 2>/dev/null || true
  fi
  rm -rf "$DATA_DIR"
}
trap cleanup EXIT

# ── build ────────────────────────────────────────────────────────────────────
echo "Building broker..."
go build -o "$ROOT/bin/broker" "$ROOT/cmd/broker/main.go"

# ── start broker (unless caller supplied --broker) ───────────────────────────
if [ -z "$BROKER" ]; then
  echo "Starting broker (data dir: $DATA_DIR)..."
  "$ROOT/bin/broker" --data-dir "$DATA_DIR" --port 9092 \
    > "$DATA_DIR/broker.log" 2>&1 &
  BROKER_PID=$!

  # Wait until the port is open (max 10 s)
  for i in $(seq 1 20); do
    nc -z localhost 9092 2>/dev/null && break
    sleep 0.5
  done
  if ! nc -z localhost 9092 2>/dev/null; then
    echo "ERROR: broker did not start. Log:"
    cat "$DATA_DIR/broker.log"
    exit 1
  fi
  echo "Broker started (PID=$BROKER_PID)"
fi

# ── run tests ────────────────────────────────────────────────────────────────
echo ""
go run "$ROOT/scripts/e2e.go"
