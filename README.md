# Real-Time Logistics Cost Intelligence Platform

A production-grade streaming data platform that simulates African export logistics, detects cost anomalies in real time, scores carriers, and surfaces optimisation opportunities — built end-to-end with Kafka, PostgreSQL, Streamlit, and MinIO.

---

## Business Problem

African exporters lose significant margin to unpredictable freight costs: carriers routinely bill above quoted rates, cheaper alternatives are overlooked at booking time, and cost data lives in spreadsheets rather than a live system. This platform replaces reactive cost management with a real-time intelligence layer.

---

## Architecture

```mermaid
flowchart TD
    SG["🚚 Shipment Generator\n3–8 shipments/min\n5-stage lifecycle"] -->|raw.shipment_events| KF
    FG["⛽ Fuel Price Generator\nevery 10–20 s\ndiesel · jet_fuel · bunker"] -->|raw.fuel_prices| KF

    KF[("Apache Kafka\nraw.shipment_events\nraw.fuel_prices\nraw.carrier_updates")]

    KF -->|consume| SP["⚙️ Stream Processor\n• anomaly detection\n• scorecard refresh\n• route recommendations\n(3 threads + timer)"]

    SP -->|INSERT / UPDATE| PG[("PostgreSQL\nlogistics_platform\nschema: logistics\n8 tables")]

    PG -->|live queries| ST["📊 Streamlit Dashboard\n4 pages · 30 s auto-refresh"]
    PG -->|queries| AN["📓 Analytics Notebooks\ncost drivers · ROI · carriers\nmode shift analysis"]
    PG -->|incremental export| LK["🗄️ MinIO Data Lake\nlogistics-lake bucket\nsnappy-compressed Parquet"]

    GR["📈 Grafana\npipeline_health dashboard\n9 panels"] -->|SQL| PG
    PR["🔥 Prometheus"] --> GR
```

---

## Capabilities

| Capability | Detail |
|---|---|
| **Real-time ingestion** | Kafka topics receive 3–8 shipments/min + fuel prices every 10–20 s |
| **Anomaly detection** | Stream processor flags shipments where actual > quoted by >15 % |
| **Carrier scoring** | Composite score (cost accuracy 50 %, on-time 30 %, trend 20 %) refreshed every 60 s |
| **Route optimisation** | Cheapest carrier/mode recommended per corridor every 60 s |
| **Data lake export** | Incremental Parquet export to MinIO with state tracking |
| **Data quality** | 12 automated checks across all 5 domain tables |
| **Analytics** | 4 Jupyter notebooks covering cost drivers, carrier negotiation, ROI, mode shift |
| **Observability** | Grafana dashboard with 9 panels + Prometheus metrics |

---

## Tech Stack

| Layer | Technology |
|---|---|
| Message broker | Apache Kafka 7.5 (Confluent) + Zookeeper |
| Database | PostgreSQL 18 (host-native) |
| Stream processing | Python · kafka-python-ng · psycopg v3 |
| Dashboard | Streamlit · Plotly (dark theme) |
| Data lake | MinIO · PyArrow · Parquet (Snappy) |
| Analytics | Jupyter · nbformat · Plotly |
| Monitoring | Grafana · Prometheus |
| Containerisation | Docker Compose (Kafka, MinIO, Grafana, Prometheus) |

---

## Quick Start

### Prerequisites
- Docker Desktop
- PostgreSQL 18 running locally on port 5432
- Python 3.11+

### 1 — Start infrastructure

```bash
docker compose up -d
```

### 2 — Initialise the database

```bash
psql -U postgres -f database/init.sql
```

### 3 — Install Python dependencies

```bash
pip install -r generators/requirements.txt
pip install -r processing/requirements.txt
pip install -r dashboards/requirements.txt
```

### 4 — Start generators and processor (3 terminals)

```bash
# Terminal 1 — shipment lifecycle events
cd generators && python shipment_generator.py

# Terminal 2 — fuel price index
cd generators && python fuel_price_generator.py

# Terminal 3 — stream processor (Kafka → PostgreSQL)
cd processing && python stream_processor.py
```

### 5 — Open the dashboard

```bash
cd dashboards && streamlit run app.py
# → http://localhost:8501
```

### 6 — Run analytics notebooks

```bash
cd analytics
python build_cost_driver_decomposition.py
python build_carrier_negotiation.py
python build_route_optimization_roi.py
python build_mode_shift_analysis.py
jupyter lab
```

### 7 — Export to data lake

```bash
cd lake && python parquet_writer.py --loop 60
```

### 8 — Run data quality checks

```bash
cd quality && python data_quality.py --verbose
```

---

## Project Structure

```
logistics-cost-intelligence/
├── docker-compose.yml          # Kafka, MinIO, Grafana, Prometheus
├── .env                        # Credentials (git-ignored)
│
├── generators/
│   ├── catalog.py              # Shared carriers, rate cards, corridors
│   ├── shipment_generator.py   # 5-stage lifecycle → raw.shipment_events
│   └── fuel_price_generator.py # Random-walk indices → raw.fuel_prices
│
├── processing/
│   └── stream_processor.py     # Kafka consumer · anomaly detection · scoring
│
├── database/
│   └── init.sql                # 8-table schema + seed data + indexes
│
├── dashboards/
│   └── app.py                  # Streamlit 4-page dashboard
│
├── analytics/
│   ├── build_cost_driver_decomposition.py
│   ├── build_carrier_negotiation.py
│   ├── build_route_optimization_roi.py
│   └── build_mode_shift_analysis.py
│
├── quality/
│   └── data_quality.py         # 12 automated checks, exit 0/1
│
├── lake/
│   └── parquet_writer.py       # Incremental PostgreSQL → MinIO Parquet export
│
├── grafana/provisioning/
│   ├── datasources/datasource.yml
│   └── dashboards/
│       ├── dashboard.yml
│       └── pipeline_health.json  # 9-panel Grafana dashboard
│
└── prometheus/
    └── prometheus.yml
```

---

## Pipeline Architecture

### Data flow

1. **Generators** simulate shipment lifecycle events (booked → picked_up → in_transit → customs_clearance → delivered) and fuel price random walks, publishing JSON to Kafka.
2. **Stream Processor** runs three consumer threads (one per topic) plus a 60-second timer thread:
   - Upserts shipment rows on every stage event
   - Flags anomalies (actual cost >15 % above quote) into `cost_anomalies`
   - Refreshes `carrier_scorecards` using weighted composite scoring
   - Inserts `route_recommendations` comparing all carrier/mode options per corridor
3. **PostgreSQL** is the single source of truth — all downstream tools query it directly.
4. **Streamlit** dashboard auto-refreshes every 30 seconds across 4 pages.
5. **Parquet writer** runs incrementally, exporting only new rows since last run, preserving state in `.export_state.json`.

### Cost variance model

| Category | Share | Variance range |
|---|---|---|
| Normal (within quote) | 70 % | −5 % to +5 % |
| Slightly over | 20 % | +5 % to +15 % |
| Anomaly | 10 % | +15 % to +40 % |

### Carrier scorecard formula

```
composite_score = cost_accuracy_pct × 0.50
                + on_time_pct       × 0.30
                + max(0, 20 − cost_trend) × 1.0
```

---

## Analytics Notebooks

| Notebook | Key questions answered |
|---|---|
| `cost_driver_decomposition` | Which cost component (base rate, fuel, customs…) drives spend? How does this vary by mode and corridor? |
| `carrier_negotiation` | Which carriers are trending upward in cost? Who should we renegotiate with? |
| `route_optimization_roi` | If we had always chosen the cheapest route, how much would we have saved? |
| `mode_shift_analysis` | For which corridors would switching air→sea save >X % with an acceptable transit penalty? |

---

## Data Quality Checks

12 automated checks across 5 domain areas:

| Domain | Check |
|---|---|
| Shipments | No invalid stage values |
| Shipments | Every shipment has a valid `carrier_id` |
| Shipments | `weight_kg > 0` |
| Shipments | `quoted_cost > 0` |
| Events | Valid `event_type` values only |
| Events | No future timestamps |
| Events | Table is not empty |
| Fuel | `price_index` in \[0.5, 2.5\] |
| Fuel | Valid `fuel_type` values only |
| Anomalies | `variance_pct > 15` for all rows |
| Carriers | `composite_score` in \[0, 100\] |
| Carriers | `cost_accuracy_pct` in \[0, 100\] |

---

## What I Would Change at Scale

| Concern | Current approach | At scale |
|---|---|---|
| **Throughput** | Single Kafka broker, single consumer per topic | Kafka cluster, consumer groups with multiple partitions |
| **State management** | In-memory Python dicts for stats | Redis or a proper metrics store |
| **DB writes** | One psycopg connection per thread | pgBouncer connection pool + batch inserts |
| **Schema evolution** | Init SQL, manual migrations | Flyway or Alembic versioned migrations |
| **Observability** | Print-based stats | Structured logging (structlog), OpenTelemetry traces |
| **Deployment** | `docker compose up` | Kubernetes (Helm charts for Kafka, MinIO, app deployments) |
| **Data lake** | Single-table Parquet per export | Delta Lake or Apache Iceberg for ACID + time-travel |
| **Notebooks** | Manual build scripts | Papermill for parameterised, scheduled execution |
| **Testing** | None | pytest + testcontainers for integration tests |
| **Security** | Plaintext credentials in `.env` | Vault or AWS Secrets Manager; Kafka SASL/SSL |

---

## Author

**Wally** — [github.com/aziscript](https://github.com/aziscript)
