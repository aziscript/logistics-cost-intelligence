"""
Data quality checks for the Logistics Cost Intelligence Platform.
Runs 12 automated checks against the logistics PostgreSQL schema.

Usage:
    python data_quality.py           # compact pass/fail summary
    python data_quality.py --verbose # full details including SQL
"""

import argparse
import sys
from dataclasses import dataclass
from typing import Callable

import psycopg

# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------
_PG = dict(
    host="localhost",
    port=5432,
    dbname="logistics_platform",
    user="postgres",
    password="postgres123",
    autocommit=True,
)

VALID_STAGES     = ("booked", "picked_up", "in_transit", "customs_clearance", "delivered")
VALID_FUEL_TYPES = ("diesel", "jet_fuel", "bunker_fuel")


def _conn():
    c = psycopg.connect(**_PG)
    c.execute("SET search_path TO logistics, public")
    return c


def _scalar(conn, sql: str) -> int | float | None:
    with conn.cursor() as cur:
        cur.execute(sql)
        row = cur.fetchone()
    return row[0] if row else None


# ---------------------------------------------------------------------------
# Check result
# ---------------------------------------------------------------------------
@dataclass
class CheckResult:
    name: str
    category: str
    passed: bool
    details: str
    sql: str = ""


# ---------------------------------------------------------------------------
# Individual checks
# ---------------------------------------------------------------------------
def _check_valid_stages(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.shipments "
        f"WHERE current_stage NOT IN {VALID_STAGES}"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="No invalid stage values",
        category="Shipments",
        passed=bad == 0,
        details=f"{bad} shipment(s) with invalid stage" if bad else "All stages valid",
        sql=sql,
    )


def _check_valid_carrier_ids(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.shipments s "
        "WHERE NOT EXISTS ("
        "  SELECT 1 FROM logistics.carriers c WHERE c.carrier_id = s.carrier_id"
        ")"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="Every shipment has a valid carrier_id",
        category="Shipments",
        passed=bad == 0,
        details=f"{bad} shipment(s) with unknown carrier" if bad else "All carrier IDs valid",
        sql=sql,
    )


def _check_weight_positive(conn) -> CheckResult:
    sql = "SELECT COUNT(*) FROM logistics.shipments WHERE weight_kg <= 0"
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="weight_kg > 0 for all shipments",
        category="Shipments",
        passed=bad == 0,
        details=f"{bad} shipment(s) with non-positive weight" if bad else "All weights positive",
        sql=sql,
    )


def _check_quoted_cost_positive(conn) -> CheckResult:
    sql = "SELECT COUNT(*) FROM logistics.shipments WHERE quoted_cost <= 0"
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="quoted_cost > 0 for all shipments",
        category="Shipments",
        passed=bad == 0,
        details=f"{bad} shipment(s) with non-positive quoted_cost" if bad else "All quoted costs positive",
        sql=sql,
    )


def _check_valid_event_types(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.shipment_events "
        f"WHERE event_type NOT IN {VALID_STAGES}"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="Valid event types only",
        category="Events",
        passed=bad == 0,
        details=f"{bad} event(s) with unknown event_type" if bad else "All event types valid",
        sql=sql,
    )


def _check_no_future_timestamps(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.shipment_events "
        "WHERE timestamp > NOW() + INTERVAL '1 minute'"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="No future timestamps in events",
        category="Events",
        passed=bad == 0,
        details=f"{bad} event(s) with future timestamps" if bad else "All timestamps in the past",
        sql=sql,
    )


def _check_events_not_empty(conn) -> CheckResult:
    sql = "SELECT COUNT(*) FROM logistics.shipment_events"
    total = _scalar(conn, sql) or 0
    return CheckResult(
        name="shipment_events table is not empty",
        category="Events",
        passed=total > 0,
        details=f"{total} event(s) found" if total else "Table is empty — generator not running?",
        sql=sql,
    )


def _check_fuel_price_index_range(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.fuel_prices "
        "WHERE price_index < 0.5 OR price_index > 2.5"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="price_index in [0.5, 2.5] for all fuel records",
        category="Fuel",
        passed=bad == 0,
        details=f"{bad} out-of-range price_index row(s)" if bad else "All indices within bounds",
        sql=sql,
    )


def _check_valid_fuel_types(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.fuel_prices "
        f"WHERE fuel_type NOT IN {VALID_FUEL_TYPES}"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="Valid fuel types only",
        category="Fuel",
        passed=bad == 0,
        details=f"{bad} record(s) with unknown fuel_type" if bad else "All fuel types valid",
        sql=sql,
    )


def _check_anomaly_variance_threshold(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.cost_anomalies "
        "WHERE variance_pct <= 15"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="variance_pct > 15 for all cost_anomalies",
        category="Anomalies",
        passed=bad == 0,
        details=f"{bad} anomaly row(s) with variance ≤ 15 %" if bad else "All anomalies above 15 % threshold",
        sql=sql,
    )


def _check_composite_score_range(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.carrier_scorecards "
        "WHERE total_shipments > 0 AND (composite_score < 0 OR composite_score > 100)"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="composite_score in [0, 100] for all scorecards",
        category="Carriers",
        passed=bad == 0,
        details=f"{bad} scorecard(s) with out-of-range composite_score" if bad else "All composite scores in range",
        sql=sql,
    )


def _check_cost_accuracy_range(conn) -> CheckResult:
    sql = (
        "SELECT COUNT(*) FROM logistics.carrier_scorecards "
        "WHERE total_shipments > 0 AND (cost_accuracy_pct < 0 OR cost_accuracy_pct > 100)"
    )
    bad = _scalar(conn, sql) or 0
    return CheckResult(
        name="cost_accuracy_pct in [0, 100] for all scorecards",
        category="Carriers",
        passed=bad == 0,
        details=f"{bad} scorecard(s) with out-of-range cost_accuracy_pct" if bad else "All accuracy values in range",
        sql=sql,
    )


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
CHECKS: list[Callable] = [
    _check_valid_stages,
    _check_valid_carrier_ids,
    _check_weight_positive,
    _check_quoted_cost_positive,
    _check_valid_event_types,
    _check_no_future_timestamps,
    _check_events_not_empty,
    _check_fuel_price_index_range,
    _check_valid_fuel_types,
    _check_anomaly_variance_threshold,
    _check_composite_score_range,
    _check_cost_accuracy_range,
]

_PASS = "\033[92m✔\033[0m"
_FAIL = "\033[91m✘\033[0m"


def run(verbose: bool = False) -> bool:
    with _conn() as conn:
        results: list[CheckResult] = [chk(conn) for chk in CHECKS]

    categories = sorted({r.category for r in results})
    all_passed = all(r.passed for r in results)

    for cat in categories:
        cat_results = [r for r in results if r.category == cat]
        print(f"\n── {cat} ──")
        for r in cat_results:
            icon = _PASS if r.passed else _FAIL
            print(f"  {icon}  {r.name}")
            if verbose or not r.passed:
                print(f"       {r.details}")
            if verbose and r.sql:
                print(f"       SQL: {r.sql.strip()}")

    passed = sum(1 for r in results if r.passed)
    total  = len(results)
    print(f"\n{'─' * 50}")
    print(f"  {passed}/{total} checks passed  {'✅ All clear' if all_passed else '❌ Issues found'}")
    print(f"{'─' * 50}\n")

    return all_passed


def main():
    parser = argparse.ArgumentParser(
        description="Data quality checks for the Logistics Cost Intelligence Platform."
    )
    parser.add_argument("--verbose", "-v", action="store_true",
                        help="Show SQL and full details for every check")
    args = parser.parse_args()

    ok = run(verbose=args.verbose)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
