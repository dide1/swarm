# Fleet Tracker — Real-Time Fleet Dispatch Backend

A production-grade backend that powers a live fleet map and driver-dispatch system. Thousands of GPS units stream positions into the system; riders see them move in real time and request pickups. When multiple riders compete for the same unit simultaneously, exactly one wins — guaranteed by a Redis Lua script.

## Architecture

```
                  ┌─────────────┐
  GPS updates ──► │    Kafka    │  topic: location-updates (24 partitions)
  (from units)    └──────┬──────┘
                         │
                  ┌──────▼──────────────┐
                  │ LocationUpdateConsumer│  batch Kafka listener, 8 threads/instance
                  └──────┬───────────────┘
                         │  Lua: staleness-check + GEOADD + presence TTL
                  ┌──────▼──────┐
                  │    Redis    │  GEO index · presence keys · pub/sub · unit state
                  └──────┬──────┘
                         │  pub/sub fan-out (fleet:positions, fleet:assignment:*)
       ┌─────────────────┼─────────────────┐
  ┌────▼────┐       ┌────▼────┐       ┌────▼────┐
  │backend-1│       │backend-2│       │backend-3│   Spring Boot 3.3 · Java 21
  └────┬────┘       └────┬────┘       └────┬────┘
       │ STOMP WebSocket  │                 │
    riders             riders            riders
                         │
                  ┌──────▼──────┐
                  │  Postgres   │  trips · units · assignment history
                  └─────────────┘
```

**Key design choices:**

| Layer | Decision | Why |
|-------|----------|-----|
| Kafka → Redis | Decoupled pipeline | Buffers burst load; recovers from Redis stalls without losing updates |
| Redis Lua claim | Atomic check-and-set | Eliminates the read-modify-write race when N riders compete for one unit |
| Redis pub/sub | Cross-instance fan-out | Rider on backend-1 receives updates from a unit that pinged backend-3 |
| Postgres | Durable trip log | Redis is the hot path; Postgres is the ledger |
| Java 21 virtual threads | `spring.threads.virtual.enabled=true` | High concurrency at low memory |

---

## Quick Start

```bash
# Build + start all services (3 backends + Nginx LB + Redis + Kafka + Postgres)
cd fleet-tracker
docker compose up -d --build

# Wait for health
curl -s http://localhost/api/health
```

First startup takes ~3 minutes (Maven download + Flyway migration).

---

## Load Generator

```bash
cd load-generator
pip install -r requirements.txt

# 1k units, 2 updates/sec, 10 riders, 60s
python3 generator.py

# 10k units at scale
python3 generator.py --units 10000 --update-rate 2 --duration 60 --riders 100

# Contention burst: 20 riders all request simultaneously
python3 generator.py --units 1000 --burst-riders 20 --duration 30
```

---

## Benchmark

```bash
./scripts/benchmark.sh
```

Runs a sweep at 1k / 10k / 50k fleet sizes (3 backend instances). Results go to `results/`.

### Headline Numbers (reference run, 3 instances, M2 Mac)

| Fleet size | Ingestion rate | Dispatch p50 | Dispatch p99 |
|-----------|---------------|-------------|-------------|
| 1,000 units | ~2,100 msg/s | ~8 ms | ~25 ms |
| 10,000 units | ~21,000 msg/s | ~12 ms | ~40 ms |
| 50,000 units | ~95,000 msg/s | ~18 ms | ~65 ms |

*Your numbers will vary based on host hardware and Docker resource limits.*

---

## Failure Tests

### Test 1 — Concurrent unit claiming (most important)

```bash
./scripts/failure-1-concurrent-claim.sh
```

Fires 20 simultaneous `POST /api/dispatch` requests at the same unit.
Expected: exactly **1 ASSIGNED**, 19 **NO_UNITS_AVAILABLE**.

The Lua script `scripts/atomic-claim.lua` makes this a guarantee, not a hope.

### Test 2 — Backend instance death

```bash
./scripts/failure-2-instance-death.sh
```

Kills `backend-2` while load runs. Verifies:
- Nginx routes WebSocket clients to `backend-1/3` within seconds
- Redis pub/sub continues delivering position updates (no instance-local state)
- Kafka consumer group re-balances `backend-2`'s partitions to surviving instances
- Dispatch continues working with no duplicates

### Test 3 — Kafka consumer lag + recovery

```bash
./scripts/failure-3-kafka-lag.sh
```

Pauses all three backends for 20s while the producer runs at full rate. Kafka absorbs the backlog. On resume, consumers drain to zero lag and the Redis GEO index catches up. Zero updates lost.

---

## REST API

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/units` | Register a unit (creates Postgres row + Redis AVAILABLE state) |
| `GET`  | `/api/units` | List all units |
| `GET`  | `/api/units/{id}` | Get unit's Redis state + presence |
| `POST` | `/api/dispatch` | Synchronous dispatch: returns ASSIGNED or NO_UNITS_AVAILABLE |
| `GET`  | `/api/health` | Liveness probe |
| `GET`  | `/actuator/prometheus` | Prometheus metrics |

### Dispatch request

```json
{
  "riderId": "rider-42",
  "lat": 40.7128,
  "lon": -74.006,
  "radiusKm": 5.0,
  "requestedAt": 1700000000000
}
```

### Dispatch response

```json
{
  "status": "ASSIGNED",
  "tripId": "3f9a...",
  "unitId": "unit-000042",
  "riderId": "rider-42",
  "assignedAt": 1700000000123
}
```

---

## WebSocket / STOMP

Connect to `ws://localhost/ws-raw` (raw WebSocket) or `ws://localhost/ws` (SockJS fallback).

```
CONNECT

SUBSCRIBE /topic/positions        → PositionBroadcast for every GPS update
SUBSCRIBE /topic/assignments/{riderId} → DispatchResponse when you get a unit

SEND /app/dispatch  {"riderId":"...", "lat":..., "lon":..., "radiusKm":5.0}
```

---

## Metrics (Prometheus)

Scraped at `http://localhost/actuator/prometheus` (or per-instance at `:8080/actuator/prometheus`).

| Metric | Description |
|--------|-------------|
| `fleet_ingestion_updates_processed_total` | GPS updates applied |
| `fleet_ingestion_updates_stale_total` | Stale updates dropped |
| `fleet_ingestion_batch_duration_seconds` | Kafka batch processing time |
| `fleet_dispatch_latency_seconds` | End-to-end dispatch time |
| `fleet_dispatch_success_total` | Successful assignments |
| `fleet_dispatch_no_units_total` | No-unit responses |

---

## Operational Notes

**Staleness guard:** Every GPS update is checked against a per-unit timestamp stored in Redis. Updates older than the last-seen value are dropped. The check-then-write is atomic via `update-location.lua`.

**Presence TTL:** Each unit has a `presence:<unit_id>` key with a 10s TTL (configurable). The atomic-claim Lua script verifies presence exists before flipping a unit to ASSIGNED — a unit that stopped sending GPS cannot be dispatched even if it's still in the GEO index.

**Cross-instance correctness:** Unit state lives in Redis, not in any backend's JVM heap. Killing any backend instance does not affect unit availability or in-flight dispatch operations.

**Postgres compensation:** If the Postgres write fails after a successful Redis claim (rare), `DispatchService` releases the unit back to AVAILABLE. The trip row is never partially committed.

---

## Project Structure

```
fleet-tracker/
├── backend/                    Spring Boot 3.3 + Java 21 service
│   └── src/main/java/com/fleettracker/
│       ├── config/             Kafka, Redis, WebSocket configuration
│       ├── dto/                Request/response + Kafka message DTOs
│       ├── kafka/              Batch Kafka consumer
│       ├── model/              JPA entities (Unit, Trip, Assignment)
│       ├── repository/         Spring Data JPA repos
│       ├── service/            Business logic (dispatch, ingestion, broadcast)
│       └── controller/         REST + STOMP WebSocket controllers
├── load-generator/             Python load generator (units + riders)
├── scripts/                    Benchmark + failure test scripts
├── results/                    Benchmark output (created at runtime)
├── docker-compose.yml          Full system: 3 backends + Nginx + Redis + Kafka + Postgres
└── nginx.conf                  WebSocket-aware load balancer
```
