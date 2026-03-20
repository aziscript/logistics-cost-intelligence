"""
Shipment lifecycle event generator.

Publishes to raw.shipment_events on Kafka.
Each shipment progresses: booked → picked_up → in_transit → customs_clearance → delivered

Run:
    pip install -r requirements.txt
    python shipment_generator.py
"""

import json
import random
import signal
import sys
import threading
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError

from catalog import CARRIERS, CORRIDORS, calculate_cost, get_cheapest_alternative

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_BROKER = "localhost:9092"
TOPIC = "raw.shipment_events"

# Compressed timing (seconds) — simulates real multi-day logistics at speed
STAGE_DELAYS: dict[str, tuple[int, int]] = {
    "booked_to_picked_up":      (5,  15),
    "picked_up_to_in_transit":  (10, 20),
    "in_transit_duration":      (30, 90),
    "customs_duration":         (10, 30),
}

# Shipment spawn rate: 3–8 per minute → one every 7.5–20 s
SPAWN_INTERVAL: tuple[float, float] = (60 / 8, 60 / 3)

# Cost-variance profile  (label, cumulative_probability, (lo_pct, hi_pct))
VARIANCE_PROFILE = [
    ("within_quote",  0.70, (-0.05,  0.05)),   # 70 % — on or slightly under quote
    ("slightly_over", 0.90, ( 0.05,  0.15)),   # 20 % — 5–15 % over
    ("anomaly",       1.00, ( 0.15,  0.40)),   # 10 % — >15 % over quote
]

# ---------------------------------------------------------------------------
# Shared stats (thread-safe)
# ---------------------------------------------------------------------------
_stats_lock = threading.Lock()
_stats: dict[str, int] = {
    "published": 0,
    "anomalies": 0,
    "errors": 0,
    "active_shipments": 0,
}


def _inc(key: str, delta: int = 1) -> None:
    with _stats_lock:
        _stats[key] += delta


def _print_stats() -> None:
    with _stats_lock:
        s = dict(_stats)
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    print(
        f"[{ts}] events={s['published']}  anomalies={s['anomalies']}"
        f"  active={s['active_shipments']}  errors={s['errors']}"
    )


# ---------------------------------------------------------------------------
# Kafka producer
# ---------------------------------------------------------------------------
def _make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
        retry_backoff_ms=300,
    )


# ---------------------------------------------------------------------------
# Shipment generation
# ---------------------------------------------------------------------------
def _pick_variance() -> tuple[str, float]:
    roll = random.random()
    for label, cumulative, (lo, hi) in VARIANCE_PROFILE:
        if roll < cumulative:
            return label, random.uniform(lo, hi)
    return "within_quote", 0.0


def generate_shipment() -> dict:
    """Build a complete shipment record with quoted/actual costs determined upfront."""
    corridor = random.choice(CORRIDORS)
    mode = random.choice(corridor["available_modes"])

    eligible_carriers = [
        cid for cid, c in CARRIERS.items() if mode in c["modes"]
    ]
    carrier_id = random.choice(eligible_carriers)
    carrier = CARRIERS[carrier_id]

    weight_kg = round(random.uniform(50.0, 2_000.0), 1)
    fuel_index = 1.0  # generators don't consume the fuel topic; use nominal index

    breakdown = calculate_cost(carrier_id, mode, weight_kg, fuel_index)
    quoted_cost = breakdown["total"]

    variance_label, variance_pct = _pick_variance()
    actual_cost = round(quoted_cost * (1.0 + variance_pct), 2)
    is_anomaly = variance_label == "anomaly"

    alt = get_cheapest_alternative(
        carrier_id, corridor["available_modes"], weight_kg, fuel_index
    )

    return {
        "shipment_id": str(uuid.uuid4()),
        "corridor": corridor["corridor_id"],
        "origin": corridor["origin"],
        "destination": corridor["destination"],
        "distance_km": corridor["distance_km"],
        "carrier_id": carrier_id,
        "carrier_name": carrier["carrier_name"],
        "transport_mode": mode,
        "weight_kg": weight_kg,
        "quoted_cost": quoted_cost,
        "actual_cost": actual_cost,            # pre-computed; only sent on 'delivered'
        "cost_variance": round(actual_cost - quoted_cost, 2),
        "variance_pct": round(variance_pct * 100, 2),
        "is_anomaly": is_anomaly,
        "cost_breakdown": breakdown,
        "cheapest_alt_carrier": alt["carrier_id"] if alt else None,
        "cheapest_alt_carrier_name": alt["carrier_name"] if alt else None,
        "cheapest_alt_mode": alt["mode"] if alt else None,
        "cheapest_alt_cost": alt["total"] if alt else None,
        "potential_savings": round(quoted_cost - alt["total"], 2) if alt else 0.0,
    }


# ---------------------------------------------------------------------------
# Lifecycle publisher (runs in its own thread per shipment)
# ---------------------------------------------------------------------------
_STAGES: list[tuple[str, str | None]] = [
    ("booked",             None),
    ("picked_up",          "booked_to_picked_up"),
    ("in_transit",         "picked_up_to_in_transit"),
    ("customs_clearance",  "in_transit_duration"),
    ("delivered",          "customs_duration"),
]


def _publish_lifecycle(
    producer: KafkaProducer,
    shipment: dict,
    shutdown: threading.Event,
) -> None:
    _inc("active_shipments")
    try:
        for stage, delay_key in _STAGES:
            if shutdown.is_set():
                break

            if delay_key:
                lo, hi = STAGE_DELAYS[delay_key]
                if shutdown.wait(timeout=random.uniform(lo, hi)):
                    break

            event: dict = {
                "shipment_id":       shipment["shipment_id"],
                "corridor":          shipment["corridor"],
                "origin":            shipment["origin"],
                "destination":       shipment["destination"],
                "distance_km":       shipment["distance_km"],
                "carrier_id":        shipment["carrier_id"],
                "carrier_name":      shipment["carrier_name"],
                "transport_mode":    shipment["transport_mode"],
                "weight_kg":         shipment["weight_kg"],
                "quoted_cost":       shipment["quoted_cost"],
                # actual_cost is only revealed at delivery
                "actual_cost":       shipment["actual_cost"] if stage == "delivered" else None,
                "cost_variance":     shipment["cost_variance"] if stage == "delivered" else None,
                "variance_pct":      shipment["variance_pct"] if stage == "delivered" else None,
                "is_anomaly":        shipment["is_anomaly"] if stage == "delivered" else None,
                "cost_breakdown":    shipment["cost_breakdown"],
                "cheapest_alt_carrier":      shipment["cheapest_alt_carrier"],
                "cheapest_alt_carrier_name": shipment["cheapest_alt_carrier_name"],
                "cheapest_alt_mode":         shipment["cheapest_alt_mode"],
                "cheapest_alt_cost":         shipment["cheapest_alt_cost"],
                "potential_savings":         shipment["potential_savings"],
                "stage":             stage,
                "timestamp":         datetime.now(timezone.utc).isoformat(),
            }

            future = producer.send(
                TOPIC, key=shipment["shipment_id"], value=event
            )
            try:
                future.get(timeout=10)
                _inc("published")
                if stage == "booked" and shipment["is_anomaly"]:
                    _inc("anomalies")
            except KafkaError as exc:
                _inc("errors")
                print(
                    f"[ERROR] send failed for {shipment['shipment_id']} "
                    f"stage={stage}: {exc}",
                    file=sys.stderr,
                )
    finally:
        _inc("active_shipments", -1)


# ---------------------------------------------------------------------------
# Stats thread
# ---------------------------------------------------------------------------
def _stats_loop(shutdown: threading.Event, interval: int = 10) -> None:
    while not shutdown.wait(timeout=interval):
        _print_stats()
    _print_stats()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    shutdown = threading.Event()

    def _handle_signal(sig, frame):
        print("\n[INFO] Shutting down — waiting for in-flight shipments…", file=sys.stderr)
        shutdown.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    producer = _make_producer()
    print(f"[INFO] Connected to Kafka at {KAFKA_BROKER}. Publishing to '{TOPIC}'…")

    stats_thread = threading.Thread(target=_stats_loop, args=(shutdown,), daemon=True)
    stats_thread.start()

    threads: list[threading.Thread] = []
    try:
        while not shutdown.is_set():
            shipment = generate_shipment()
            t = threading.Thread(
                target=_publish_lifecycle,
                args=(producer, shipment, shutdown),
                daemon=True,
            )
            t.start()
            threads.append(t)

            # Prune finished threads to avoid unbounded growth
            threads = [t for t in threads if t.is_alive()]

            shutdown.wait(timeout=random.uniform(*SPAWN_INTERVAL))
    finally:
        print(f"[INFO] Joining {len([t for t in threads if t.is_alive()])} threads…", file=sys.stderr)
        for t in threads:
            t.join(timeout=180)
        producer.flush()
        producer.close()
        print("[INFO] Shipment generator stopped.", file=sys.stderr)


if __name__ == "__main__":
    main()
