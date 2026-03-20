"""
MinIO Parquet Writer — incremental export from PostgreSQL to the data lake.

Exports:
  • logistics.shipment_events  → s3://logistics-lake/shipment_events/YYYY/MM/DD/
  • logistics.fuel_prices      → s3://logistics-lake/fuel_prices/YYYY/MM/DD/

State is tracked in lake/.export_state.json so only new rows are exported
on each run.  Safe to run as a cron job or loop.

Run:
    pip install -r requirements.txt
    python parquet_writer.py
    python parquet_writer.py --loop 60   # run every 60 seconds
"""

import argparse
import decimal
import io
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psycopg
import psycopg.rows
import pyarrow as pa
import pyarrow.parquet as pq
from minio import Minio
from minio.error import S3Error

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
MINIO_ENDPOINT  = os.getenv("MINIO_ENDPOINT",       "localhost:9000")
MINIO_ACCESS    = os.getenv("MINIO_ROOT_USER",       "minioadmin")
MINIO_SECRET    = os.getenv("MINIO_ROOT_PASSWORD",   "minioadmin123")
BUCKET          = "logistics-lake"

PG_HOST         = os.getenv("PG_HOST",     "localhost")
PG_PORT         = int(os.getenv("PG_PORT", "5432"))
PG_DBNAME       = os.getenv("PG_DBNAME",   "logistics_platform")
PG_USER         = os.getenv("PG_USER",     "postgres")
PG_PASSWORD     = os.getenv("PG_PASSWORD", "postgres123")

STATE_FILE = Path(__file__).parent / ".export_state.json"

_DEFAULT_STATE = {
    "shipment_events": {"last_id": 0},
    "fuel_prices":     {"last_id": 0},
}

# ---------------------------------------------------------------------------
# State helpers
# ---------------------------------------------------------------------------

def _load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text())
        except (json.JSONDecodeError, KeyError):
            pass
    return json.loads(json.dumps(_DEFAULT_STATE))


def _save_state(state: dict) -> None:
    STATE_FILE.write_text(json.dumps(state, indent=2))


# ---------------------------------------------------------------------------
# Type-safe DataFrame conversion
# ---------------------------------------------------------------------------

def _clean_df(rows: list[dict]) -> pd.DataFrame:
    """Convert psycopg dict rows to a DataFrame, coercing non-Arrow-safe types."""
    if not rows:
        return pd.DataFrame()
    clean = []
    for row in rows:
        cleaned_row = {}
        for k, v in row.items():
            if isinstance(v, uuid.UUID):
                cleaned_row[k] = str(v)
            elif isinstance(v, decimal.Decimal):
                cleaned_row[k] = float(v)
            elif isinstance(v, datetime):
                cleaned_row[k] = v.isoformat()
            elif isinstance(v, dict):
                cleaned_row[k] = json.dumps(v)
            else:
                cleaned_row[k] = v
        clean.append(cleaned_row)
    return pd.DataFrame(clean)


# ---------------------------------------------------------------------------
# PostgreSQL helpers
# ---------------------------------------------------------------------------

def _pg_connect() -> psycopg.Connection:
    conn = psycopg.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DBNAME,
        user=PG_USER, password=PG_PASSWORD,
        autocommit=True,
    )
    conn.execute("SET search_path TO logistics, public")
    return conn


def _fetch_shipment_events(conn, last_id: int) -> tuple[list[dict], int]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT se.event_id,
                   se.shipment_id,
                   se.event_type,
                   se.cost_component_snapshot,
                   se.timestamp,
                   s.origin,
                   s.destination,
                   s.corridor,
                   s.carrier_id,
                   s.transport_mode,
                   s.weight_kg,
                   s.quoted_cost,
                   s.actual_cost
            FROM   logistics.shipment_events se
            JOIN   logistics.shipments s ON s.shipment_id = se.shipment_id
            WHERE  se.event_id > %s
            ORDER  BY se.event_id
            LIMIT  10000
            """,
            (last_id,),
        )
        rows = cur.fetchall()
    new_last = rows[-1]["event_id"] if rows else last_id
    return rows, new_last


def _fetch_fuel_prices(conn, last_id: int) -> tuple[list[dict], int]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT id, fuel_type, price_index, change_pct, timestamp
            FROM   logistics.fuel_prices
            WHERE  id > %s
            ORDER  BY id
            LIMIT  10000
            """,
            (last_id,),
        )
        rows = cur.fetchall()
    new_last = rows[-1]["id"] if rows else last_id
    return rows, new_last


# ---------------------------------------------------------------------------
# MinIO helpers
# ---------------------------------------------------------------------------

def _minio_client() -> Minio:
    return Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)


def _ensure_bucket(client: Minio) -> None:
    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
        print(f"[INFO] Created bucket '{BUCKET}'")


def _upload_parquet(client: Minio, df: pd.DataFrame, prefix: str) -> str:
    """Convert DataFrame to Parquet bytes and upload to MinIO. Returns object path."""
    table = pa.Table.from_pandas(df, preserve_index=False)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    size = buf.getbuffer().nbytes

    now = datetime.now(timezone.utc)
    object_name = (
        f"{prefix}/{now.year:04d}/{now.month:02d}/{now.day:02d}/"
        f"{now.strftime('%H%M%S')}_{len(df)}rows.parquet"
    )
    client.put_object(BUCKET, object_name, buf, length=size, content_type="application/octet-stream")
    return object_name


# ---------------------------------------------------------------------------
# Export loop
# ---------------------------------------------------------------------------

def export_once() -> dict:
    state   = _load_state()
    client  = _minio_client()
    _ensure_bucket(client)
    summary = {"shipment_events": 0, "fuel_prices": 0}

    with _pg_connect() as conn:
        # Shipment events
        rows, new_id = _fetch_shipment_events(conn, state["shipment_events"]["last_id"])
        if rows:
            df = _clean_df(rows)
            path = _upload_parquet(client, df, "shipment_events")
            state["shipment_events"]["last_id"] = new_id
            state["shipment_events"]["last_export"] = datetime.now(timezone.utc).isoformat()
            summary["shipment_events"] = len(rows)
            print(f"[INFO] shipment_events: exported {len(rows)} rows → {path}")

        # Fuel prices
        rows, new_id = _fetch_fuel_prices(conn, state["fuel_prices"]["last_id"])
        if rows:
            df = _clean_df(rows)
            path = _upload_parquet(client, df, "fuel_prices")
            state["fuel_prices"]["last_id"] = new_id
            state["fuel_prices"]["last_export"] = datetime.now(timezone.utc).isoformat()
            summary["fuel_prices"] = len(rows)
            print(f"[INFO] fuel_prices: exported {len(rows)} rows → {path}")

    _save_state(state)

    if not any(summary.values()):
        print(f"[INFO] No new rows to export (state: {state})")

    return summary


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Export PostgreSQL data to MinIO as Parquet.")
    parser.add_argument("--loop", type=int, metavar="SECONDS",
                        help="Run continuously every N seconds (omit for one-shot)")
    args = parser.parse_args()

    print(f"[INFO] Parquet writer — MinIO={MINIO_ENDPOINT}  bucket={BUCKET}")

    if args.loop:
        print(f"[INFO] Loop mode: exporting every {args.loop} s. Ctrl+C to stop.")
        while True:
            try:
                export_once()
            except S3Error as exc:
                print(f"[ERROR] MinIO: {exc}")
            except Exception as exc:
                print(f"[ERROR] {exc}")
            time.sleep(args.loop)
    else:
        export_once()


if __name__ == "__main__":
    main()
