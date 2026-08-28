#!/usr/bin/env python3
"""
Fleet Tracker Load Generator
=============================
Simulates units streaming GPS updates into Kafka, riders subscribing
via WebSocket, and concurrent dispatch requests.

Usage examples:
  # 10k units at 2 updates/sec, 50 riders, 60 seconds
  python3 generator.py --units 10000 --update-rate 2 --duration 60 --riders 50

  # Burst contention test: 20 riders all request in same spot simultaneously
  python3 generator.py --units 1000 --duration 30 --burst-riders 20

  # Full benchmark sweep (called by scripts/benchmark.sh)
  python3 generator.py --units 50000 --update-rate 2 --duration 120 --riders 100 \
    --output ../results/bench_50k.json
"""

import argparse
import asyncio
import json
import math
import os
import random
import signal
import statistics
import sys
import time
import threading
from dataclasses import dataclass, field
from typing import Optional

try:
    from confluent_kafka import Producer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("[WARN] confluent-kafka not installed; Kafka production disabled. "
          "Install: pip install confluent-kafka", file=sys.stderr)

try:
    import websockets
    WS_AVAILABLE = True
except ImportError:
    WS_AVAILABLE = False
    print("[WARN] websockets not installed; WebSocket riders disabled. "
          "Install: pip install websockets", file=sys.stderr)

# ── Default bounding box: Manhattan ──────────────────────────────────────────
LAT_MIN, LAT_MAX = 40.700, 40.780
LON_MIN, LON_MAX = -74.020, -73.950
MOVE_DELTA = 0.0005   # ~55m per tick


@dataclass
class Metrics:
    produced:    int   = 0
    dispatched:  int   = 0
    assigned:    int   = 0
    no_units:    int   = 0
    dispatch_latencies_ms: list = field(default_factory=list)
    ws_connected: int  = 0
    ws_messages:  int  = 0
    start_time:   float = field(default_factory=time.time)


metrics = Metrics()
_shutdown  = threading.Event()
_trip_ids: list = []       # trip IDs pending completion (thread-safe via GIL for append/pop)
_trip_lock = threading.Lock()


# ─────────────────────────────────────────────────────────────────────────────
# Unit (GPS producer)
# ─────────────────────────────────────────────────────────────────────────────

class Unit:
    def __init__(self, unit_id: str):
        self.unit_id = unit_id
        self.lat = random.uniform(LAT_MIN, LAT_MAX)
        self.lon = random.uniform(LON_MIN, LON_MAX)

    def move(self):
        self.lat += random.uniform(-MOVE_DELTA, MOVE_DELTA)
        self.lon += random.uniform(-MOVE_DELTA, MOVE_DELTA)
        # keep within bounding box
        self.lat = max(LAT_MIN, min(LAT_MAX, self.lat))
        self.lon = max(LON_MIN, min(LON_MAX, self.lon))

    def location_update(self) -> dict:
        return {
            "unitId":    self.unit_id,
            "lat":       round(self.lat, 6),
            "lon":       round(self.lon, 6),
            "timestamp": int(time.time() * 1000),
        }


def run_trip_completer(base_url: str, complete_rate: float, duration: int):
    """Background thread: completes assigned trips at the given rate (trips/s)."""
    import urllib.request
    interval = 1.0 / complete_rate if complete_rate > 0 else 999
    deadline  = time.time() + duration
    completed = 0

    print(f"[completer] Starting at {complete_rate} completions/s")

    while not _shutdown.is_set() and time.time() < deadline:
        trip_id = None
        with _trip_lock:
            if _trip_ids:
                trip_id = _trip_ids.pop(0)

        if trip_id:
            url = f"{base_url}/api/trips/{trip_id}/complete"
            try:
                req = urllib.request.Request(url, method="POST")
                with urllib.request.urlopen(req, timeout=5) as resp:
                    if resp.status == 200:
                        completed += 1
            except Exception:
                pass
        else:
            time.sleep(0.05)
            continue

        time.sleep(interval)

    print(f"[completer] Done. Completed {completed} trips.")


def run_unit_producer(units: list, update_rate: float,
                      kafka_brokers: str, duration: int):
    """Runs in a background thread. Produces GPS updates for all units."""
    if not KAFKA_AVAILABLE:
        print("[producer] confluent-kafka unavailable — skipping Kafka production")
        return

    producer = Producer({
        "bootstrap.servers":              kafka_brokers,
        "linger.ms":                      5,
        "batch.size":                     65536,
        "acks":                           1,
        "compression.type":               "lz4",
        "queue.buffering.max.messages":   500000,
        "queue.buffering.max.kbytes":     524288,   # 512 MB
    })

    interval     = 1.0 / update_rate
    deadline     = time.time() + duration
    units_slice  = list(units)

    print(f"[producer] Starting {len(units_slice)} units "
          f"@ {update_rate} updates/s each → "
          f"{len(units_slice) * update_rate:.0f} msg/s target")

    report_every = 5.0
    last_report  = time.time()
    batch_produced = 0

    while not _shutdown.is_set() and time.time() < deadline:
        tick_start = time.time()

        for unit in units_slice:
            unit.move()
            msg = json.dumps(unit.location_update()).encode()
            try:
                producer.produce(
                    "location-updates",
                    key=unit.unit_id.encode(),
                    value=msg,
                )
                batch_produced += 1
            except BufferError:
                # Queue full: flush synchronously and retry once
                producer.flush(timeout=2)
                try:
                    producer.produce(
                        "location-updates",
                        key=unit.unit_id.encode(),
                        value=msg,
                    )
                    batch_produced += 1
                except BufferError:
                    pass  # drop update under sustained backpressure

        # Poll to handle delivery callbacks and avoid buffer overflow
        producer.poll(0)

        now = time.time()
        metrics.produced += batch_produced
        batch_produced = 0

        if now - last_report >= report_every:
            rate = metrics.produced / max(1, now - metrics.start_time)
            print(f"[producer] {metrics.produced:,} msgs sent | {rate:.0f} msg/s avg")
            last_report = now

        # Sleep for the remainder of the tick window
        elapsed = time.time() - tick_start
        if elapsed < interval:
            time.sleep(interval - elapsed)

    producer.flush(timeout=10)
    print(f"[producer] Done. Total produced: {metrics.produced:,}")


# ─────────────────────────────────────────────────────────────────────────────
# Rider (WebSocket client)
# ─────────────────────────────────────────────────────────────────────────────

async def run_rider(rider_id: str, ws_url: str,
                    dispatch_interval: float, duration: int):
    """Single async rider: connects, subscribes, sends dispatch requests."""
    deadline = time.time() + duration
    lat = random.uniform(LAT_MIN, LAT_MAX)
    lon = random.uniform(LON_MIN, LON_MAX)

    try:
        async with websockets.connect(
                ws_url,
                ping_interval=20,
                ping_timeout=10,
                close_timeout=5) as ws:

            metrics.ws_connected += 1

            # STOMP CONNECT frame
            await ws.send(
                "CONNECT\n"
                "accept-version:1.2\n"
                "heart-beat:10000,10000\n"
                "\n\x00"
            )

            # Subscribe to fleet positions + own assignment channel
            await ws.send(
                f"SUBSCRIBE\nid:sub-0\ndestination:/topic/positions\n\n\x00"
            )
            await ws.send(
                f"SUBSCRIBE\nid:sub-1\n"
                f"destination:/topic/assignments/{rider_id}\n\n\x00"
            )

            last_dispatch = 0.0

            async def send_dispatch():
                nonlocal last_dispatch
                req = json.dumps({
                    "riderId":     rider_id,
                    "lat":         lat,
                    "lon":         lon,
                    "radiusKm":    2.0,
                    "requestedAt": int(time.time() * 1000),
                })
                sent_at = time.time()
                await ws.send(
                    f"SEND\ndestination:/app/dispatch\ncontent-type:application/json\n\n"
                    f"{req}\x00"
                )
                metrics.dispatched += 1
                last_dispatch = sent_at

            while not _shutdown.is_set() and time.time() < deadline:
                # Send periodic dispatch requests
                if time.time() - last_dispatch >= dispatch_interval:
                    await send_dispatch()

                try:
                    frame = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    metrics.ws_messages += 1

                    # Parse STOMP frame to find assignment messages
                    if "/topic/assignments/" in frame and "ASSIGNED" in frame:
                        body_start = frame.find("\n\n") + 2
                        body = frame[body_start:].rstrip("\x00")
                        try:
                            data = json.loads(body)
                            if data.get("status") == "ASSIGNED":
                                latency_ms = (time.time() - last_dispatch) * 1000
                                metrics.dispatch_latencies_ms.append(latency_ms)
                                metrics.assigned += 1
                                trip_id = data.get("tripId")
                                if trip_id:
                                    with _trip_lock:
                                        _trip_ids.append(trip_id)
                            elif data.get("status") == "NO_UNITS_AVAILABLE":
                                metrics.no_units += 1
                        except json.JSONDecodeError:
                            pass

                except asyncio.TimeoutError:
                    pass

    except Exception as e:
        if not _shutdown.is_set():
            print(f"[rider-{rider_id}] error: {e}")
    finally:
        if metrics.ws_connected > 0:
            metrics.ws_connected -= 1


async def run_burst_riders(rider_count: int, ws_url: str, duration: int):
    """Launch burst_count riders simultaneously — tests concurrent claim contention."""
    print(f"[burst] Launching {rider_count} simultaneous riders for contention test")
    tasks = [
        asyncio.create_task(
            run_rider(f"burst-rider-{i}", ws_url, dispatch_interval=2.0, duration=duration)
        )
        for i in range(rider_count)
    ]
    await asyncio.gather(*tasks, return_exceptions=True)


async def run_all_riders(rider_count: int, ws_url: str,
                         dispatch_interval: float, duration: int):
    tasks = [
        asyncio.create_task(
            run_rider(f"rider-{i}", ws_url, dispatch_interval, duration)
        )
        for i in range(rider_count)
    ]
    await asyncio.gather(*tasks, return_exceptions=True)


# ─────────────────────────────────────────────────────────────────────────────
# Results reporting
# ─────────────────────────────────────────────────────────────────────────────

def print_report(duration: int, output_file: Optional[str]):
    elapsed    = max(1, time.time() - metrics.start_time)
    lats       = sorted(metrics.dispatch_latencies_ms)
    p50        = statistics.median(lats) if lats else 0
    p95        = lats[int(len(lats) * 0.95)] if lats else 0
    p99        = lats[int(len(lats) * 0.99)] if lats else 0
    ingestion  = metrics.produced / elapsed

    report = {
        "summary": {
            "duration_s":         round(elapsed, 1),
            "units_simulated":    args_snapshot["units"],
            "update_rate":        args_snapshot["update_rate"],
            "riders":             args_snapshot["riders"],
        },
        "ingestion": {
            "total_produced":     metrics.produced,
            "throughput_msg_s":   round(ingestion, 1),
        },
        "dispatch": {
            "total_requests":     metrics.dispatched,
            "assigned":           metrics.assigned,
            "no_units_available": metrics.no_units,
            "latency_p50_ms":     round(p50, 1),
            "latency_p95_ms":     round(p95, 1),
            "latency_p99_ms":     round(p99, 1),
        },
        "websocket": {
            "messages_received":  metrics.ws_messages,
        },
    }

    print("\n══════════════════════════════════════════════")
    print("  FLEET TRACKER BENCHMARK RESULTS")
    print("══════════════════════════════════════════════")
    print(f"  Duration:           {elapsed:.1f}s")
    print(f"  Units simulated:    {args_snapshot['units']:,}")
    print(f"  Ingestion rate:     {ingestion:,.0f} msg/s")
    print(f"  Dispatch requests:  {metrics.dispatched}")
    print(f"  Assigned:           {metrics.assigned}")
    print(f"  No units:           {metrics.no_units}")
    print(f"  Dispatch p50:       {p50:.1f} ms")
    print(f"  Dispatch p95:       {p95:.1f} ms")
    print(f"  Dispatch p99:       {p99:.1f} ms")
    print(f"  WS messages recv:   {metrics.ws_messages:,}")
    print("══════════════════════════════════════════════\n")

    if output_file:
        os.makedirs(os.path.dirname(output_file) if os.path.dirname(output_file) else ".", exist_ok=True)
        with open(output_file, "w") as f:
            json.dump(report, f, indent=2)
        print(f"Results written to {output_file}")


args_snapshot: dict = {}


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────

def main():
    global args_snapshot

    parser = argparse.ArgumentParser(description="Fleet Tracker Load Generator")
    parser.add_argument("--units",          type=int,   default=1000,
                        help="Number of simulated GPS units (default 1000)")
    parser.add_argument("--update-rate",    type=float, default=2.0,
                        help="GPS updates per second per unit (default 2.0)")
    parser.add_argument("--duration",       type=int,   default=60,
                        help="Test duration in seconds (default 60)")
    parser.add_argument("--riders",         type=int,   default=10,
                        help="Concurrent rider WebSocket connections (default 10)")
    parser.add_argument("--dispatch-rate",  type=float, default=0.5,
                        help="Dispatch requests per second per rider (default 0.5)")
    parser.add_argument("--burst-riders",   type=int,   default=0,
                        help="Additional burst riders for contention test (default 0)")
    parser.add_argument("--kafka-brokers",  type=str,   default="localhost:19092",
                        help="Kafka bootstrap servers (default localhost:19092)")
    parser.add_argument("--ws-url",         type=str,   default="ws://localhost/ws-raw",
                        help="WebSocket URL (default ws://localhost/ws-raw)")
    parser.add_argument("--output",         type=str,   default=None,
                        help="JSON output file path (default stdout only)")
    parser.add_argument("--no-kafka",       action="store_true",
                        help="Skip Kafka production (benchmark WebSocket only)")
    parser.add_argument("--no-websocket",   action="store_true",
                        help="Skip WebSocket riders (benchmark Kafka only)")
    parser.add_argument("--complete-rate",  type=float, default=0.0,
                        help="Rate (trips/s) at which assigned trips are completed, "
                             "releasing units back to AVAILABLE (default 0 = disabled)")
    parser.add_argument("--api-url",        type=str,   default="http://localhost",
                        help="Base URL for REST API calls, e.g. trip completion "
                             "(default http://localhost)")
    args = parser.parse_args()

    args_snapshot = {
        "units":       args.units,
        "update_rate": args.update_rate,
        "riders":      args.riders,
    }

    dispatch_interval = 1.0 / args.dispatch_rate if args.dispatch_rate > 0 else 999

    print(f"Fleet Tracker Load Generator")
    print(f"  Units:        {args.units:,}")
    print(f"  Update rate:  {args.update_rate}/s per unit")
    print(f"  Target rate:  {args.units * args.update_rate:,.0f} msg/s")
    print(f"  Duration:     {args.duration}s")
    print(f"  Riders:       {args.riders}")
    print(f"  Burst riders: {args.burst_riders}")
    print(f"  Kafka:        {args.kafka_brokers}")
    print(f"  WebSocket:    {args.ws_url}")
    print()

    signal.signal(signal.SIGINT,  lambda *_: _shutdown.set())
    signal.signal(signal.SIGTERM, lambda *_: _shutdown.set())

    units = [Unit(f"unit-{i:06d}") for i in range(args.units)]

    # Trip completer runs in a background thread (optional)
    completer_thread = None
    if args.complete_rate > 0:
        completer_thread = threading.Thread(
            target=run_trip_completer,
            args=(args.api_url, args.complete_rate, args.duration),
            daemon=True,
        )
        completer_thread.start()

    # Kafka producer runs in a background thread
    producer_thread = None
    if not args.no_kafka:
        producer_thread = threading.Thread(
            target=run_unit_producer,
            args=(units, args.update_rate, args.kafka_brokers, args.duration),
            daemon=True,
        )
        producer_thread.start()

    # WebSocket riders run in an asyncio event loop
    if not args.no_websocket and WS_AVAILABLE:
        async def rider_main():
            tasks = []
            if args.riders > 0:
                tasks.append(run_all_riders(
                    args.riders, args.ws_url, dispatch_interval, args.duration))
            if args.burst_riders > 0:
                tasks.append(run_burst_riders(
                    args.burst_riders, args.ws_url, args.duration))
            await asyncio.gather(*tasks, return_exceptions=True)

        try:
            asyncio.run(rider_main())
        except KeyboardInterrupt:
            _shutdown.set()
    else:
        # No WebSocket — just wait for the duration
        try:
            time.sleep(args.duration)
        except KeyboardInterrupt:
            _shutdown.set()

    _shutdown.set()
    if producer_thread:
        producer_thread.join(timeout=15)
    if completer_thread:
        completer_thread.join(timeout=10)

    print_report(args.duration, args.output)


if __name__ == "__main__":
    main()
