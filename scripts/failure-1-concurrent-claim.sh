#!/usr/bin/env bash
# failure-1-concurrent-claim.sh
#
# FAILURE TEST 1: Concurrent unit claiming
# =========================================
# Proves that the Lua atomic-claim script guarantees exactly one winner
# when N riders simultaneously request a unit.
#
# Expected result: exactly 1 ASSIGNED, all others NO_UNITS_AVAILABLE.
#
# Requires: system up (docker compose up -d) and redis-cli on PATH.

set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost}"
RIDER_COUNT="${RIDER_COUNT:-20}"
UNIT_ID="failure-test-unit-1"

# Coordinates well south of Manhattan benchmark zone (40.700-40.780).
# Benchmark units never appear here, so GEORADIUS hits only our seeded unit.
UNIT_LAT="40.5000"
UNIT_LON="-74.0060"

r() { docker exec swarm-redis-1 redis-cli "$@"; }

echo ""
echo "══════════════════════════════════════════════"
echo "  FAILURE TEST 1: Concurrent Unit Claiming"
echo "  Riders competing: $RIDER_COUNT"
echo "══════════════════════════════════════════════"

# ── 1. Seed the unit ──────────────────────────────────────────────────────────
echo ""
echo "[setup] Registering unit $UNIT_ID in Postgres + Redis"

curl -sf -X POST "$BASE_URL/api/units" \
    -H "Content-Type: application/json" \
    -d "{\"id\":\"$UNIT_ID\"}" | python3 -m json.tool 2>/dev/null || true

# Place unit outside the Manhattan benchmark zone; tiny radius ensures
# the GEORADIUS search only returns this unit.
r GEOADD units:geo "$UNIT_LON" "$UNIT_LAT" "$UNIT_ID"
r SET "unit:state:$UNIT_ID" AVAILABLE
r SET "presence:$UNIT_ID" ONLINE EX 60

echo "[setup] Unit state: $(r GET "unit:state:$UNIT_ID")"

# ── 2. Fire N concurrent requests ─────────────────────────────────────────────
echo ""
echo "[test] Firing $RIDER_COUNT simultaneous dispatch requests..."
echo ""

RESULTS_FILE="/tmp/ft-failure1-results.txt"
: > "$RESULTS_FILE"

for i in $(seq 1 "$RIDER_COUNT"); do
    (
        RESP=$(curl -sf -X POST "$BASE_URL/api/dispatch" \
            -H "Content-Type: application/json" \
            -d "{
                \"riderId\": \"rider-$i\",
                \"lat\":     $UNIT_LAT,
                \"lon\":     $UNIT_LON,
                \"radiusKm\": 0.1,
                \"requestedAt\": $(date +%s000)
            }" 2>/dev/null)
        STATUS=$(echo "$RESP" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('status','ERROR'))" 2>/dev/null || echo "PARSE_ERROR")
        echo "rider-$i → $STATUS" >> "$RESULTS_FILE"
    ) &
done

wait   # all background jobs complete

# ── 3. Tally results ──────────────────────────────────────────────────────────
echo "[results]"
cat "$RESULTS_FILE" | sort

ASSIGNED=$(grep -c "ASSIGNED$" "$RESULTS_FILE" 2>/dev/null || true)
NO_UNITS=$(grep -c "NO_UNITS_AVAILABLE" "$RESULTS_FILE" 2>/dev/null || true)
ERRORS=$(grep -c "ERROR\|PARSE_ERROR" "$RESULTS_FILE" 2>/dev/null || true)

echo ""
echo "  ASSIGNED:            $ASSIGNED  (expected: 1)"
echo "  NO_UNITS_AVAILABLE:  $NO_UNITS  (expected: $((RIDER_COUNT - 1)))"
echo "  Errors:              $ERRORS    (expected: 0)"
echo ""
echo "  Redis unit state:    $(r GET "unit:state:$UNIT_ID")"
echo ""

if [ "$ASSIGNED" -eq 1 ] && [ "$NO_UNITS" -eq $((RIDER_COUNT - 1)) ]; then
    echo "  ✓ PASS — exactly one rider won the unit"
else
    echo "  ✗ FAIL — unexpected assignment count"
    exit 1
fi
