#!/usr/bin/env bash
# benchmark.sh — Full benchmark sweep across fleet sizes and instance counts.
#
# Usage:
#   ./scripts/benchmark.sh
#
# Results written to results/bench_<size>_<instances>i.json
# Requires:  docker compose up -d  before running

set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost}"
KAFKA_BROKERS="${KAFKA_BROKERS:-localhost:19092}"
WS_URL="${WS_URL:-ws://localhost/ws-raw}"
RESULTS_DIR="$(cd "$(dirname "$0")/.." && pwd)/results"
GEN="$(cd "$(dirname "$0")/.." && pwd)/load-generator/generator.py"

mkdir -p "$RESULTS_DIR"

# ── helpers ───────────────────────────────────────────────────────────────────

wait_healthy() {
    echo -n "Waiting for backend health..."
    for i in $(seq 1 60); do
        if curl -sf "$BASE_URL/api/health" > /dev/null 2>&1; then
            echo " OK"
            return 0
        fi
        sleep 2
        echo -n "."
    done
    echo " TIMEOUT"
    exit 1
}

run_bench() {
    local fleet_size=$1
    local duration=$2
    local riders=$3
    local tag=$4
    local outfile="$RESULTS_DIR/bench_${fleet_size}u_${tag}.json"

    echo ""
    echo "══════════════════════════════════════════════"
    echo "  Fleet: ${fleet_size} units | Riders: ${riders} | ${tag}"
    echo "══════════════════════════════════════════════"

    python3 "$GEN" \
        --units        "$fleet_size" \
        --update-rate  2 \
        --duration     "$duration" \
        --riders       "$riders" \
        --dispatch-rate 1.0 \
        --kafka-brokers "$KAFKA_BROKERS" \
        --ws-url        "$WS_URL" \
        --output        "$outfile"

    echo "  → saved $outfile"
}

# ── main sweep ────────────────────────────────────────────────────────────────

wait_healthy

echo ""
echo "Fleet Tracker Benchmark — $(date)"
echo "Base URL:      $BASE_URL"
echo "Kafka brokers: $KAFKA_BROKERS"
echo ""

# Phase 1: scale fleet size, 3 instances up
for fleet in 1000 10000 50000; do
    run_bench "$fleet" 90 100 "3instances"
    # 30s cooldown between runs to let Redis/Kafka settle
    echo "Cooling down 30s..."
    sleep 30
done

# Phase 2: scale instances for 10k fleet
# (scale down to 1 and 2 instances by stopping backends externally)
# This step is documented in README; we just note the command here.
echo ""
echo "─────────────────────────────────────────────"
echo "To run instance-scaling benchmarks manually:"
echo "  docker compose stop backend-3"
echo "  ./scripts/benchmark.sh  # re-run for 2-instance reading"
echo "  docker compose stop backend-2"
echo "  ./scripts/benchmark.sh  # re-run for 1-instance reading"
echo "─────────────────────────────────────────────"

echo ""
echo "Benchmark complete. Results in $RESULTS_DIR/"
ls -lh "$RESULTS_DIR"/*.json 2>/dev/null || true
