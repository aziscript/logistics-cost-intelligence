-- =============================================================================
-- Logistics Cost Intelligence Platform — PostgreSQL Schema
-- Database: logistics_platform | Schema: logistics
--
-- Run as superuser:
--   psql -U postgres -f init.sql
-- =============================================================================

-- Create the database (skip if it already exists)
SELECT 'CREATE DATABASE logistics_platform'
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = 'logistics_platform'
)\gexec

\c logistics_platform

-- Create and activate schema
CREATE SCHEMA IF NOT EXISTS logistics;
SET search_path TO logistics, public;

-- =============================================================================
-- Tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS logistics.carriers (
    carrier_id   VARCHAR(50)  PRIMARY KEY,
    carrier_name VARCHAR(100) NOT NULL,
    modes        TEXT[]       NOT NULL,
    regions      TEXT[]       NOT NULL,
    created_at   TIMESTAMPTZ  DEFAULT NOW()
);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS logistics.carrier_rate_cards (
    id                 SERIAL       PRIMARY KEY,
    carrier_id         VARCHAR(50)  NOT NULL REFERENCES logistics.carriers (carrier_id),
    transport_mode     VARCHAR(20)  NOT NULL,
    base_rate          NUMERIC(10, 4) NOT NULL,   -- USD per kg
    fuel_surcharge_pct NUMERIC(6,  4) NOT NULL,
    transit_min_days   INTEGER      NOT NULL,
    transit_max_days   INTEGER      NOT NULL,
    effective_from     TIMESTAMPTZ  DEFAULT NOW(),
    UNIQUE (carrier_id, transport_mode)
);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS logistics.shipments (
    shipment_id          UUID         PRIMARY KEY,
    origin               VARCHAR(100) NOT NULL,
    destination          VARCHAR(100) NOT NULL,
    corridor             VARCHAR(20)  NOT NULL,
    carrier_id           VARCHAR(50)  NOT NULL,
    transport_mode       VARCHAR(20)  NOT NULL,
    weight_kg            NUMERIC(10, 2) NOT NULL,
    quoted_cost          NUMERIC(12, 2) NOT NULL,
    actual_cost          NUMERIC(12, 2),           -- populated at delivery
    cost_variance        NUMERIC(12, 2),
    variance_pct         NUMERIC(8,  4),
    is_anomaly           BOOLEAN      DEFAULT FALSE,
    cheapest_alt_cost    NUMERIC(12, 2),
    cheapest_alt_carrier VARCHAR(50),
    current_stage        VARCHAR(30)  NOT NULL DEFAULT 'booked',
    created_at           TIMESTAMPTZ  DEFAULT NOW(),
    delivered_at         TIMESTAMPTZ
);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS logistics.shipment_events (
    event_id                BIGSERIAL    PRIMARY KEY,
    shipment_id             UUID         NOT NULL REFERENCES logistics.shipments (shipment_id),
    event_type              VARCHAR(30)  NOT NULL,
    cost_component_snapshot JSONB,
    timestamp               TIMESTAMPTZ  NOT NULL
);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS logistics.fuel_prices (
    id          SERIAL       PRIMARY KEY,
    fuel_type   VARCHAR(20)  NOT NULL,
    price_index NUMERIC(8, 4) NOT NULL,
    change_pct  NUMERIC(8, 4) NOT NULL,
    timestamp   TIMESTAMPTZ  NOT NULL
);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS logistics.cost_anomalies (
    id           SERIAL       PRIMARY KEY,
    shipment_id  UUID         NOT NULL,
    carrier_id   VARCHAR(50)  NOT NULL,
    quoted_cost  NUMERIC(12, 2) NOT NULL,
    actual_cost  NUMERIC(12, 2) NOT NULL,
    variance_pct NUMERIC(8,  4) NOT NULL,
    detected_at  TIMESTAMPTZ  DEFAULT NOW()
);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS logistics.route_recommendations (
    id                  SERIAL       PRIMARY KEY,
    corridor            VARCHAR(20)  NOT NULL,
    current_carrier     VARCHAR(50)  NOT NULL,
    current_cost        NUMERIC(12, 2) NOT NULL,
    recommended_carrier VARCHAR(50)  NOT NULL,
    recommended_cost    NUMERIC(12, 2) NOT NULL,
    savings_pct         NUMERIC(8,  4) NOT NULL,
    transport_mode      VARCHAR(20)  NOT NULL,
    created_at          TIMESTAMPTZ  DEFAULT NOW()
);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS logistics.carrier_scorecards (
    carrier_id        VARCHAR(50)  PRIMARY KEY REFERENCES logistics.carriers (carrier_id),
    carrier_name      VARCHAR(100) NOT NULL,
    total_shipments   INTEGER      DEFAULT 0,
    cost_accuracy_pct NUMERIC(8, 4) DEFAULT 0,   -- % shipments with |variance| ≤ 5 %
    on_time_pct       NUMERIC(8, 4) DEFAULT 0,   -- % shipments that are non-anomaly
    avg_transit_days  NUMERIC(8, 4) DEFAULT 0,   -- compressed sim seconds → simulated days
    cost_trend        NUMERIC(8, 4) DEFAULT 0,   -- avg variance_pct; positive = costs rising
    composite_score   NUMERIC(8, 4) DEFAULT 0,   -- weighted 0–100
    last_updated      TIMESTAMPTZ  DEFAULT NOW()
);

-- =============================================================================
-- Seed data — carriers
-- =============================================================================

INSERT INTO logistics.carriers (carrier_id, carrier_name, modes, regions) VALUES
    ('SWIFT_ROAD',  'SwiftRoad Logistics',  ARRAY['road'],         ARRAY['West Africa', 'Central Africa']),
    ('SKY_FREIGHT', 'SkyFreight Express',   ARRAY['air'],          ARRAY['Africa', 'Europe', 'Asia', 'Americas']),
    ('OCEAN_LINK',  'OceanLink Shipping',   ARRAY['sea'],          ARRAY['Africa', 'Europe', 'Asia', 'Americas']),
    ('IRON_RAIL',   'IronRail Freight',     ARRAY['rail'],         ARRAY['East Africa', 'Southern Africa']),
    ('MULTIMODE',   'MultiMode Connect',    ARRAY['road', 'rail'], ARRAY['Africa']),
    ('PANAFRICA',   'PanAfrica Cargo',      ARRAY['road', 'air'],  ARRAY['Africa', 'Middle East', 'Europe'])
ON CONFLICT (carrier_id) DO NOTHING;

-- =============================================================================
-- Seed data — rate cards
-- =============================================================================

INSERT INTO logistics.carrier_rate_cards
    (carrier_id, transport_mode, base_rate, fuel_surcharge_pct, transit_min_days, transit_max_days)
VALUES
    ('SWIFT_ROAD',  'road', 1.2000, 0.1500,  3,  8),
    ('SKY_FREIGHT', 'air',  5.5000, 0.3500,  1,  3),
    ('OCEAN_LINK',  'sea',  0.1800, 0.1000, 18, 45),
    ('IRON_RAIL',   'rail', 0.6500, 0.1200,  7, 14),
    ('MULTIMODE',   'road', 1.3500, 0.1800,  4, 10),
    ('MULTIMODE',   'rail', 0.7200, 0.1300,  8, 16),
    ('PANAFRICA',   'road', 1.5000, 0.2000,  5, 12),
    ('PANAFRICA',   'air',  6.2000, 0.4000,  1,  2)
ON CONFLICT (carrier_id, transport_mode) DO NOTHING;

-- =============================================================================
-- Seed carrier_scorecards — one placeholder row per carrier,
-- populated in real-time by the stream processor
-- =============================================================================

INSERT INTO logistics.carrier_scorecards (carrier_id, carrier_name)
SELECT carrier_id, carrier_name
FROM   logistics.carriers
ON CONFLICT (carrier_id) DO NOTHING;

-- =============================================================================
-- Indexes
-- =============================================================================

CREATE INDEX IF NOT EXISTS idx_shipments_carrier
    ON logistics.shipments (carrier_id);
CREATE INDEX IF NOT EXISTS idx_shipments_corridor
    ON logistics.shipments (corridor);
CREATE INDEX IF NOT EXISTS idx_shipments_stage
    ON logistics.shipments (current_stage);
CREATE INDEX IF NOT EXISTS idx_shipments_created_at
    ON logistics.shipments (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_shipments_anomaly
    ON logistics.shipments (is_anomaly)
    WHERE is_anomaly = TRUE;

CREATE INDEX IF NOT EXISTS idx_events_shipment_id
    ON logistics.shipment_events (shipment_id);
CREATE INDEX IF NOT EXISTS idx_events_timestamp
    ON logistics.shipment_events (timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_events_type
    ON logistics.shipment_events (event_type);

CREATE INDEX IF NOT EXISTS idx_fuel_type
    ON logistics.fuel_prices (fuel_type);
CREATE INDEX IF NOT EXISTS idx_fuel_timestamp
    ON logistics.fuel_prices (timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_carrier
    ON logistics.cost_anomalies (carrier_id);
CREATE INDEX IF NOT EXISTS idx_anomalies_detected
    ON logistics.cost_anomalies (detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_recommendations_corridor
    ON logistics.route_recommendations (corridor);
CREATE INDEX IF NOT EXISTS idx_recommendations_created
    ON logistics.route_recommendations (created_at DESC);
