"""
Stream processor for the Logistics Cost Intelligence Platform.

Consumes three Kafka topics in parallel threads and writes to PostgreSQL:
  raw.shipment_events  → shipments, shipment_events, cost_anomalies
  raw.fuel_prices      → fuel_prices
  raw.carrier_updates  → logged / reserved for future use

Every 60 seconds:
  • Refreshes carrier_scorecards
  • Generates route_recommendations

Run:
    pip install -r requirements.txt
    python stream_processor.py
"""

import json
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone

import psycopg
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_BROKER    = os.getenv("KAFKA_BROKER",    "localhost:9092")
PG_HOST         = os.getenv("PG_HOST",         "localhost")
PG_PORT         = os.getenv("PG_PORT",         "5432")
PG_DBNAME       = os.getenv("PG_DBNAME",       "logistics_platform")
PG_USER         = os.getenv("PG_USER",         "postgres")
PG_PASSWORD     = os.getenv("PG_PASSWORD",     "postgres123")

GROUP_ID        = "logistics-processor"
ANOMALY_PCT     = 15.0    # variance threshold for anomaly detection
SCORER_INTERVAL = 60      # seconds between scorecard/recommendation refresh
STATS_INTERVAL  = 10      # seconds between stats prints

TOPICS = {
    "shipments":        "raw.shipment_events",
    "fuel":             "raw.fuel_prices",
    "carrier_updates":  "raw.carrier_updates",
}

# Corridor→available_modes mapping (mirrors catalog.py — avoids cross-directory import)
_CORRIDORS: list[tuple[str, list[str]]] = [
    ("LOS-RTM", ["sea", "air"]),
    ("LOS-PVG", ["sea", "air"]),
    ("NBO-DXB", ["air", "sea"]),
    ("ACC-HAM", ["sea", "air"]),
    ("DKR-JFK", ["sea", "air"]),
    ("ABJ-SIN", ["sea", "air"]),
    ("DLA-BOM", ["sea", "air"]),
    ("KAN-BSB", ["air", "sea"]),
]

# ---------------------------------------------------------------------------
# Shared stats (thread-safe)
# ---------------------------------------------------------------------------
_stats_lock = threading.Lock()
_stats: dict[str, int] = {
    "shipment_events":    0,
    "fuel_events":        0,
    "carrier_events":     0,
    "anomalies_detected": 0,
    "scorecard_runs":     0,
    "recommendation_runs": 0,
    "errors":             0,
}


def _inc(key: str, delta: int = 1) -> None:
    with _stats_lock:
        _stats[key] += delta


def _print_stats() -> None:
    with _stats_lock:
        s = dict(_stats)
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    print(
        f"[{ts}] shipment_events={s['shipment_events']}"
        f"  fuel={s['fuel_events']}"
        f"  carrier={s['carrier_events']}"
        f"  anomalies={s['anomalies_detected']}"
        f"  scorecards={s['scorecard_runs']}"
        f"  recommendations={s['recommendation_runs']}"
        f"  errors={s['errors']}"
    )


# ---------------------------------------------------------------------------
# PostgreSQL helpers
# ---------------------------------------------------------------------------
def _pg_connect() -> psycopg.Connection:
    conn = psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DBNAME,
        user=PG_USER,
        password=PG_PASSWORD,
        autocommit=True,
    )
    conn.execute("SET search_path TO logistics, public")
    return conn


# ---------------------------------------------------------------------------
# Shipment event processor
# ---------------------------------------------------------------------------
def _process_shipment_event(cur: psycopg.Cursor, event: dict) -> None:
    sid    = event["shipment_id"]
    stage  = event["stage"]
    ts     = event["timestamp"]

    # 1. Upsert shipment row — insert on first event, update stage on subsequent
    cur.execute(
        """
        INSERT INTO logistics.shipments
            (shipment_id, origin, destination, corridor, carrier_id,
             transport_mode, weight_kg, quoted_cost,
             cheapest_alt_cost, cheapest_alt_carrier, current_stage, created_at)
        VALUES
            (%(shipment_id)s, %(origin)s, %(destination)s, %(corridor)s,
             %(carrier_id)s, %(transport_mode)s, %(weight_kg)s, %(quoted_cost)s,
             %(cheapest_alt_cost)s, %(cheapest_alt_carrier)s, %(stage)s, %(timestamp)s)
        ON CONFLICT (shipment_id) DO UPDATE
            SET current_stage = EXCLUDED.current_stage
        """,
        {
            "shipment_id":        sid,
            "origin":             event.get("origin"),
            "destination":        event.get("destination"),
            "corridor":           event.get("corridor"),
            "carrier_id":         event.get("carrier_id"),
            "transport_mode":     event.get("transport_mode"),
            "weight_kg":          event.get("weight_kg"),
            "quoted_cost":        event.get("quoted_cost"),
            "cheapest_alt_cost":  event.get("cheapest_alt_cost"),
            "cheapest_alt_carrier": event.get("cheapest_alt_carrier"),
            "stage":              stage,
            "timestamp":          ts,
        },
    )

    # 2. Insert event record
    cur.execute(
        """
        INSERT INTO logistics.shipment_events
            (shipment_id, event_type, cost_component_snapshot, timestamp)
        VALUES (%s, %s, %s::jsonb, %s)
        """,
        (
            sid,
            stage,
            json.dumps(event.get("cost_breakdown")),
            ts,
        ),
    )

    # 3. On delivery: finalise costs and detect anomalies
    if stage == "delivered":
        actual_cost  = event.get("actual_cost")
        quoted_cost  = event.get("quoted_cost")
        cost_variance = event.get("cost_variance")

        if actual_cost is not None and quoted_cost:
            variance_pct = ((actual_cost - quoted_cost) / quoted_cost) * 100
            is_anomaly   = variance_pct > ANOMALY_PCT

            cur.execute(
                """
                UPDATE logistics.shipments
                SET actual_cost  = %s,
                    cost_variance = %s,
                    variance_pct  = %s,
                    is_anomaly    = %s,
                    delivered_at  = %s
                WHERE shipment_id = %s
                """,
                (
                    actual_cost,
                    cost_variance,
                    round(variance_pct, 4),
                    is_anomaly,
                    ts,
                    sid,
                ),
            )

            if is_anomaly:
                cur.execute(
                    """
                    INSERT INTO logistics.cost_anomalies
                        (shipment_id, carrier_id, quoted_cost, actual_cost,
                         variance_pct, detected_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        sid,
                        event.get("carrier_id"),
                        quoted_cost,
                        actual_cost,
                        round(variance_pct, 4),
                        ts,
                    ),
                )
                _inc("anomalies_detected")


# ---------------------------------------------------------------------------
# Fuel price processor
# ---------------------------------------------------------------------------
def _process_fuel_event(cur: psycopg.Cursor, event: dict) -> None:
    cur.execute(
        """
        INSERT INTO logistics.fuel_prices (fuel_type, price_index, change_pct, timestamp)
        VALUES (%s, %s, %s, %s)
        """,
        (
            event["fuel_type"],
            event["price_index"],
            event["change_pct"],
            event["timestamp"],
        ),
    )


# ---------------------------------------------------------------------------
# Scorecard updater
# ---------------------------------------------------------------------------
def _update_scorecards(conn: psycopg.Connection) -> None:
    """
    Recompute carrier_scorecards from delivered shipments.

    composite_score = cost_accuracy_pct × 0.50
                    + on_time_pct       × 0.30
                    + headroom_score    × 0.20   (20 pts max, shrinks as cost trend rises)
    """
    with conn.transaction():
        conn.execute(
            """
            WITH delivered AS (
                SELECT
                    carrier_id,
                    COUNT(*)                                                      AS total,
                    AVG(CASE WHEN ABS(variance_pct) <= 5 THEN 100.0 ELSE 0.0 END) AS cost_accuracy,
                    AVG(CASE WHEN NOT is_anomaly        THEN 100.0 ELSE 0.0 END)  AS on_time,
                    AVG(COALESCE(variance_pct, 0))                                AS cost_trend,
                    AVG(
                        EXTRACT(EPOCH FROM (delivered_at - created_at)) / 3600.0
                    )                                                              AS avg_transit_hours
                FROM logistics.shipments
                WHERE current_stage = 'delivered'
                GROUP BY carrier_id
            )
            UPDATE logistics.carrier_scorecards cs
            SET
                total_shipments   = d.total,
                cost_accuracy_pct = ROUND(d.cost_accuracy::NUMERIC, 4),
                on_time_pct       = ROUND(d.on_time::NUMERIC, 4),
                avg_transit_days  = ROUND((d.avg_transit_hours / 24.0)::NUMERIC, 4),
                cost_trend        = ROUND(d.cost_trend::NUMERIC, 4),
                composite_score   = ROUND(
                    (d.cost_accuracy * 0.50
                     + d.on_time     * 0.30
                     + GREATEST(0.0, 20.0 - d.cost_trend) * 1.0
                    )::NUMERIC, 4
                ),
                last_updated      = NOW()
            FROM delivered d
            WHERE cs.carrier_id = d.carrier_id
            """
        )
    _inc("scorecard_runs")


# ---------------------------------------------------------------------------
# Route recommendation generator
# ---------------------------------------------------------------------------
def _generate_recommendations(conn: psycopg.Connection) -> None:
    """
    For each corridor, fetch carrier rate cards from the DB, compute costs at
    a standard weight (500 kg), then record the cheapest vs most expensive pair.
    """
    # Read rate cards outside a transaction (plain autocommit SELECT)
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT crc.carrier_id, crc.transport_mode,
                   crc.base_rate, crc.fuel_surcharge_pct,
                   COALESCE(cs.composite_score, 70) AS composite_score,
                   c.carrier_name
            FROM   logistics.carrier_rate_cards crc
            JOIN   logistics.carriers          c  ON c.carrier_id  = crc.carrier_id
            LEFT JOIN logistics.carrier_scorecards cs ON cs.carrier_id = crc.carrier_id
            """
        )
        rate_rows = cur.fetchall()

    # Build mode → [carrier options] lookup
    mode_carriers: dict[str, list[dict]] = {}
    for row in rate_rows:
        mode_carriers.setdefault(row["transport_mode"], []).append(row)

    std_weight = 500.0   # kg — standard comparison weight

    with conn.transaction():
        with conn.cursor() as ins:
            for corridor_id, modes in _CORRIDORS:
                options: list[dict] = []
                for mode in modes:
                    for carrier in mode_carriers.get(mode, []):
                        base           = float(carrier["base_rate"]) * std_weight
                        fuel_surcharge = base * float(carrier["fuel_surcharge_pct"])
                        weight_premium = base * 0.04   # 500 kg tier
                        customs_fee    = base * 0.03
                        insurance      = base * 0.01
                        total_cost     = round(base + fuel_surcharge + weight_premium + customs_fee + insurance, 2)
                        options.append({
                            "carrier_id":      carrier["carrier_id"],
                            "carrier_name":    carrier["carrier_name"],
                            "mode":            mode,
                            "cost":            total_cost,
                            "composite_score": float(carrier["composite_score"]),
                        })

                if len(options) < 2:
                    continue

                options.sort(key=lambda x: x["cost"])
                cheapest       = options[0]
                most_expensive = options[-1]

                if cheapest["carrier_id"] == most_expensive["carrier_id"]:
                    continue

                savings_pct = round(
                    (most_expensive["cost"] - cheapest["cost"])
                    / most_expensive["cost"] * 100,
                    4,
                )

                ins.execute(
                    """
                    INSERT INTO logistics.route_recommendations
                        (corridor, current_carrier, current_cost,
                         recommended_carrier, recommended_cost, savings_pct, transport_mode)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        corridor_id,
                        most_expensive["carrier_id"],
                        most_expensive["cost"],
                        cheapest["carrier_id"],
                        cheapest["cost"],
                        savings_pct,
                        cheapest["mode"],
                    ),
                )

    _inc("recommendation_runs")


# ---------------------------------------------------------------------------
# Consumer thread factory
# ---------------------------------------------------------------------------
def _make_consumer(topic: str) -> KafkaConsumer:
    return KafkaConsumer(
        topic,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=1_000,    # unblock every second to check shutdown
        enable_auto_commit=True,
        auto_commit_interval_ms=5_000,
    )


def _consume_shipments(shutdown: threading.Event) -> None:
    conn = _pg_connect()
    consumer = _make_consumer(TOPICS["shipments"])
    print(f"[INFO] Consuming '{TOPICS['shipments']}'…")
    try:
        while not shutdown.is_set():
            try:
                for msg in consumer:
                    if shutdown.is_set():
                        break
                    try:
                        with conn.transaction():
                            with conn.cursor() as cur:
                                _process_shipment_event(cur, msg.value)
                        _inc("shipment_events")
                    except Exception as exc:
                        _inc("errors")
                        print(f"[ERROR] shipment event: {exc}", file=sys.stderr)
            except StopIteration:
                pass   # consumer_timeout_ms expired — loop back and check shutdown
    finally:
        consumer.close()
        conn.close()


def _consume_fuel(shutdown: threading.Event) -> None:
    conn = _pg_connect()
    consumer = _make_consumer(TOPICS["fuel"])
    print(f"[INFO] Consuming '{TOPICS['fuel']}'…")
    try:
        while not shutdown.is_set():
            try:
                for msg in consumer:
                    if shutdown.is_set():
                        break
                    try:
                        with conn.transaction():
                            with conn.cursor() as cur:
                                _process_fuel_event(cur, msg.value)
                        _inc("fuel_events")
                    except Exception as exc:
                        _inc("errors")
                        print(f"[ERROR] fuel event: {exc}", file=sys.stderr)
            except StopIteration:
                pass
    finally:
        consumer.close()
        conn.close()


def _consume_carrier_updates(shutdown: threading.Event) -> None:
    """Placeholder consumer — topic exists for future carrier-rate change events."""
    consumer = _make_consumer(TOPICS["carrier_updates"])
    print(f"[INFO] Consuming '{TOPICS['carrier_updates']}' (standby)…")
    try:
        while not shutdown.is_set():
            try:
                for msg in consumer:
                    if shutdown.is_set():
                        break
                    _inc("carrier_events")
                    # Future: update carrier_rate_cards on receipt
            except StopIteration:
                pass
    finally:
        consumer.close()


# ---------------------------------------------------------------------------
# Scorer / recommender thread
# ---------------------------------------------------------------------------
def _scorer_loop(shutdown: threading.Event) -> None:
    """Wakes every SCORER_INTERVAL seconds to refresh scorecards and recommendations."""
    conn = _pg_connect()
    print(f"[INFO] Scorer thread started — interval {SCORER_INTERVAL} s.")
    try:
        while not shutdown.wait(timeout=SCORER_INTERVAL):
            try:
                _update_scorecards(conn)
                _generate_recommendations(conn)
            except Exception as exc:
                _inc("errors")
                print(f"[ERROR] scorer: {exc}", file=sys.stderr)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Stats thread
# ---------------------------------------------------------------------------
def _stats_loop(shutdown: threading.Event) -> None:
    while not shutdown.wait(timeout=STATS_INTERVAL):
        _print_stats()
    _print_stats()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    shutdown = threading.Event()

    def _handle_signal(sig, frame):
        print("\n[INFO] Shutting down stream processor…", file=sys.stderr)
        shutdown.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    print(
        f"[INFO] Stream processor starting — "
        f"Kafka={KAFKA_BROKER}  PostgreSQL={PG_HOST}:{PG_PORT}/{PG_DBNAME}"
    )

    threads: list[threading.Thread] = [
        threading.Thread(target=_consume_shipments,      args=(shutdown,), name="consumer-shipments",  daemon=True),
        threading.Thread(target=_consume_fuel,           args=(shutdown,), name="consumer-fuel",       daemon=True),
        threading.Thread(target=_consume_carrier_updates, args=(shutdown,), name="consumer-carriers",  daemon=True),
        threading.Thread(target=_scorer_loop,            args=(shutdown,), name="scorer",              daemon=True),
        threading.Thread(target=_stats_loop,             args=(shutdown,), name="stats",               daemon=True),
    ]

    for t in threads:
        t.start()

    try:
        while not shutdown.is_set():
            time.sleep(1)
    finally:
        print("[INFO] Waiting for threads to finish…", file=sys.stderr)
        for t in threads:
            t.join(timeout=15)
        print("[INFO] Stream processor stopped.", file=sys.stderr)


if __name__ == "__main__":
    main()
