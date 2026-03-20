"""
Fuel price index generator.

Publishes random-walk price indices to raw.fuel_prices on Kafka.
Tracks three fuel types used by different transport modes:
  • diesel     → road, rail
  • jet_fuel   → air
  • bunker_fuel → sea

Run:
    pip install -r requirements.txt
    python fuel_price_generator.py
"""

import json
import random
import signal
import sys
import threading
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_BROKER = "localhost:9092"
TOPIC = "raw.fuel_prices"

FUEL_TYPES: list[str] = ["diesel", "jet_fuel", "bunker_fuel"]

# Random-walk parameters
PRICE_INDEX_INIT: float = 1.0     # nominal baseline
PRICE_INDEX_MIN:  float = 0.50    # floor (extreme supply glut)
PRICE_INDEX_MAX:  float = 2.50    # ceiling (extreme supply shock)
WALK_STEP_MIN:    float = 0.01
WALK_STEP_MAX:    float = 0.05

# Publish interval: all three fuel types updated together every 10–20 s
PUBLISH_INTERVAL: tuple[int, int] = (10, 20)

# ---------------------------------------------------------------------------
# Stats (thread-safe)
# ---------------------------------------------------------------------------
_stats_lock = threading.Lock()
_stats: dict[str, int] = {"published": 0, "errors": 0}


def _inc(key: str, delta: int = 1) -> None:
    with _stats_lock:
        _stats[key] += delta


def _print_stats(trackers: dict) -> None:
    with _stats_lock:
        s = dict(_stats)
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    idx_str = "  ".join(
        f"{ft}={t.price_index:.4f}" for ft, t in trackers.items()
    )
    print(f"[{ts}] published={s['published']}  errors={s['errors']}  | {idx_str}")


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
# Price tracker — one instance per fuel type
# ---------------------------------------------------------------------------
class FuelTracker:
    """
    Maintains a random-walk price index for one fuel type.

    The walk has a mild upward bias (55 % chance of moving up) to simulate
    long-run inflation pressure, bounded by [PRICE_INDEX_MIN, PRICE_INDEX_MAX].
    """

    def __init__(self, fuel_type: str, init_index: float = PRICE_INDEX_INIT) -> None:
        self.fuel_type = fuel_type
        self.price_index = init_index
        self._prev_index = init_index

    def step(self) -> dict:
        """Apply one random-walk step and return the Kafka event payload."""
        self._prev_index = self.price_index

        direction = 1 if random.random() < 0.55 else -1
        delta = direction * random.uniform(WALK_STEP_MIN, WALK_STEP_MAX)

        self.price_index = max(
            PRICE_INDEX_MIN,
            min(PRICE_INDEX_MAX, self.price_index + delta),
        )

        change_pct = round(
            (self.price_index - self._prev_index) / self._prev_index * 100, 4
        )

        return {
            "fuel_type":      self.fuel_type,
            "price_index":    round(self.price_index, 4),
            "previous_index": round(self._prev_index, 4),
            "change_pct":     change_pct,
            "timestamp":      datetime.now(timezone.utc).isoformat(),
        }


# ---------------------------------------------------------------------------
# Stats thread
# ---------------------------------------------------------------------------
def _stats_loop(
    shutdown: threading.Event,
    trackers: dict[str, FuelTracker],
    interval: int = 30,
) -> None:
    while not shutdown.wait(timeout=interval):
        _print_stats(trackers)
    _print_stats(trackers)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    shutdown = threading.Event()

    def _handle_signal(sig, frame):
        print("\n[INFO] Shutting down gracefully…", file=sys.stderr)
        shutdown.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    producer = _make_producer()
    trackers = {ft: FuelTracker(ft) for ft in FUEL_TYPES}
    print(
        f"[INFO] Connected to Kafka at {KAFKA_BROKER}. "
        f"Publishing to '{TOPIC}' every {PUBLISH_INTERVAL[0]}–{PUBLISH_INTERVAL[1]} s…"
    )

    stats_thread = threading.Thread(
        target=_stats_loop, args=(shutdown, trackers), daemon=True
    )
    stats_thread.start()

    try:
        while not shutdown.is_set():
            for fuel_type, tracker in trackers.items():
                event = tracker.step()
                future = producer.send(TOPIC, key=fuel_type, value=event)
                try:
                    future.get(timeout=10)
                    _inc("published")
                except KafkaError as exc:
                    _inc("errors")
                    print(f"[ERROR] {fuel_type}: {exc}", file=sys.stderr)

            shutdown.wait(timeout=random.uniform(*PUBLISH_INTERVAL))
    finally:
        producer.flush()
        producer.close()
        print("[INFO] Fuel price generator stopped.", file=sys.stderr)


if __name__ == "__main__":
    main()
