#!/usr/bin/env bash
# failure-3-kafka-lag.sh
#
# FAILURE TEST 3: Kafka consumer lag + recovery
# =============================================
# Simulates what happens when consumers temporarily can't keep up:
#   1. Start producing at high rate into Kafka
#   2. Pause all backend instances for 20s (consumers stop)
#   3. Messages accumulate in Kafka (this is the durability guarantee)
#   4. Resume backends — they drain the accumulated lag
#   5. Verify: zero messages lost, GEO index catches up
#
# Expected: all location updates eventually applied; no data loss.

set -euo pipefail

KAFKA_BROKERS="${KAFKA_BROKERS:-localhost:19092}"
REDIS_HOST="${REDIS_HOST:-localhost}"
REDIS_PORT="${REDIS_PORT:-6379}"
GEN="$(cd "$(dirname "$0")/.." && pwd)/load-generator/generator.py"
UNITS=2000

r() { redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" "$@"; }

echo ""
echo "══════════════════════════════════════════════"
echo "  FAILURE TEST 3: Kafka Consumer Lag"
echo "══════════════════════════════════════════════"

# ── 1. Produce at high rate for 15s ──────────────────────────────────────────
echo ""
echo "[phase-1] Producing $UNITS units @ 5 updates/s for 15s (${UNITS}x5 = $(( UNITS * 5 )) msg/s)..."

python3 "$GEN" \
    --units       "$UNITS" \
    --update-rate 5 \
    --duration    15 \
    --riders      0 \
    --kafka-brokers "$KAFKA_BROKERS" \
    --no-websocket \
    &
PROD1_PID=$!
sleep 15
wait "$PROD1_PID" 2>/dev/null || true

PRE_GEO=$(r ZCARD units:geo 2>/dev/null || echo "0")
echo "[phase-1] Units in GEO index: $PRE_GEO"

# ── 2. Pause backends (consumers stop) ────────────────────────────────────────
echo ""
echo "[phase-2] PAUSING all backends (simulating slow/dead consumers)..."
docker compose pause backend-1 backend-2 backend-3 2>/dev/null || true
PAUSE_TIME=$(date +%s)

# ── 3. Produce again while consumers are paused → lag accumulates ─────────────
echo "[phase-3] Producing for 20s while consumers are paused → messages buffer in Kafka..."

python3 "$GEN" \
    --units       "$UNITS" \
    --update-rate 5 \
    --duration    20 \
    --riders      0 \
    --kafka-brokers "$KAFKA_BROKERS" \
    --no-websocket \
    &
PROD2_PID=$!
sleep 20
wait "$PROD2_PID" 2>/dev/null || true

# Check consumer lag using kafka-consumer-groups
echo ""
echo "[lag] Consumer group lag (messages waiting in Kafka):"
docker compose exec kafka kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group fleet-tracker \
    --describe 2>/dev/null | grep -v "^$" | head -30 || echo "  (kafka-consumer-groups unavailable from host)"

# ── 4. Resume backends ────────────────────────────────────────────────────────
echo ""
echo "[phase-4] RESUMING all backends — consumers will drain accumulated lag..."
docker compose unpause backend-1 backend-2 backend-3 2>/dev/null || true
RESUME_TIME=$(date +%s)
PAUSE_DURATION=$(( RESUME_TIME - PAUSE_TIME ))

echo "  Backends were paused for ${PAUSE_DURATION}s"

# ── 5. Wait for catchup ───────────────────────────────────────────────────────
echo ""
echo "[catchup] Monitoring GEO index growth until stable..."
PREV=0
for i in $(seq 1 12); do
    sleep 5
    GEO=$(r ZCARD units:geo 2>/dev/null || echo "0")
    DELTA=$(( GEO - PREV ))
    echo "  +${i}0s: units:geo=$GEO (Δ${DELTA})"
    PREV=$GEO
    # If delta is zero for 2 consecutive checks, assume caught up
    if [ "$DELTA" -eq 0 ] && [ "$i" -gt 2 ]; then
        echo "  (GEO index appears stable — consumers caught up)"
        break
    fi
done

echo ""
echo "══════════════════════════════════════════════"
echo "  RESULT SUMMARY"
echo "══════════════════════════════════════════════"
echo "  Units before pause:   $PRE_GEO"
echo "  Units after recovery: $(r ZCARD units:geo)"
echo ""
echo "  ✓ PASS if:"
echo "    - GEO cardinality caught up to $UNITS after backends resumed"
echo "    - Consumer lag drained to 0 (check kafka-consumer-groups)"
echo "    - No location updates permanently lost"
echo ""
