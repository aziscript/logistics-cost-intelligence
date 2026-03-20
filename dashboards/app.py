"""
Logistics Cost Intelligence Platform — Streamlit Dashboard
4-page real-time dashboard connected to PostgreSQL (schema: logistics).
Auto-refreshes every 30 seconds.

Run:
    pip install -r requirements.txt
    streamlit run app.py
"""

import psycopg
import psycopg.rows
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st
from datetime import datetime, timezone

try:
    from streamlit_autorefresh import st_autorefresh
    _has_autorefresh = True
except ImportError:
    _has_autorefresh = False

# ---------------------------------------------------------------------------
# Global plotly theme
# ---------------------------------------------------------------------------
pio.templates.default = "plotly_dark"
CHART_BG = "#1a1f2e"

# ---------------------------------------------------------------------------
# Page config — must be first Streamlit call
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="Logistics Cost Intelligence",
    page_icon="🚢",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Auto-refresh every 30 seconds
if _has_autorefresh:
    st_autorefresh(interval=30_000, key="dashboard_refresh")

# ---------------------------------------------------------------------------
# PostgreSQL helpers
# ---------------------------------------------------------------------------
_PG = dict(
    host="localhost",
    port=5432,
    dbname="logistics_platform",
    user="postgres",
    password="postgres123",
    autocommit=True,
)


def _conn():
    c = psycopg.connect(**_PG)
    c.execute("SET search_path TO logistics, public")
    return c


def query(sql: str, params=None) -> pd.DataFrame:
    with _conn() as conn:
        with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
            cur.execute(sql, params or [])
            rows = cur.fetchall()
    return pd.DataFrame(rows) if rows else pd.DataFrame()


def scalar(sql: str, params=None, default=0):
    with _conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params or [])
            row = cur.fetchone()
    return row[0] if row and row[0] is not None else default


# ---------------------------------------------------------------------------
# Sidebar navigation
# ---------------------------------------------------------------------------
PAGES = [
    "📦 Cost Overview",
    "🏢 Carrier Intelligence",
    "🗺️ Route Optimization",
    "🚨 Cost Anomalies",
]

st.sidebar.title("🚀 Logistics Intelligence")
st.sidebar.caption(f"Last refresh: {datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}")
page = st.sidebar.radio("Navigation", PAGES, label_visibility="collapsed")
st.sidebar.divider()
if _has_autorefresh:
    st.sidebar.caption("🔄 Auto-refreshes every 30 s")
else:
    if st.sidebar.button("🔄 Refresh now"):
        st.rerun()
    st.sidebar.caption("Install streamlit-autorefresh for auto-refresh")

# ===========================================================================
# PAGE 1 — Cost Overview
# ===========================================================================
if page == PAGES[0]:
    st.title("📦 Cost Overview")

    # Metric cards
    total_shipments = scalar("SELECT COUNT(*) FROM logistics.shipments")
    total_cost = scalar(
        "SELECT COALESCE(SUM(actual_cost), SUM(quoted_cost)) FROM logistics.shipments"
    )
    avg_variance = scalar(
        "SELECT COALESCE(AVG(ABS(variance_pct)), 0) FROM logistics.shipments "
        "WHERE variance_pct IS NOT NULL"
    )
    anomaly_count = scalar("SELECT COUNT(*) FROM logistics.cost_anomalies")

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Shipments", f"{int(total_shipments):,}")
    c2.metric("Total Cost (USD)", f"${float(total_cost):,.0f}")
    c3.metric("Avg Variance %", f"{float(avg_variance):.2f}%")
    c4.metric("Cost Anomalies", f"{int(anomaly_count):,}")

    st.divider()
    col_l, col_r = st.columns(2)

    with col_l:
        st.subheader("Cost by Transport Mode")
        df_mode = query("""
            SELECT transport_mode,
                   COUNT(*) AS shipments,
                   SUM(COALESCE(actual_cost, quoted_cost)) AS total_cost
            FROM   logistics.shipments
            GROUP  BY transport_mode
            ORDER  BY total_cost DESC
        """)
        if not df_mode.empty:
            fig = px.bar(
                df_mode, x="transport_mode", y="total_cost",
                color="transport_mode", template="plotly_dark",
                labels={"total_cost": "Total Cost (USD)", "transport_mode": "Mode"},
                color_discrete_sequence=px.colors.qualitative.Bold,
            )
            fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG, showlegend=False)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No shipment data yet.")

    with col_r:
        st.subheader("Cost Trend Over Time")
        df_trend = query("""
            SELECT date_trunc('hour', created_at) AS hour,
                   SUM(quoted_cost)               AS quoted,
                   COUNT(*)                       AS shipments
            FROM   logistics.shipments
            GROUP  BY hour
            ORDER  BY hour
        """)
        if not df_trend.empty:
            fig = px.line(
                df_trend, x="hour", y="quoted",
                template="plotly_dark",
                labels={"quoted": "Quoted Cost (USD)", "hour": "Time"},
                markers=True,
            )
            fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No trend data yet.")

    st.subheader("Latest 10 Shipment Events")
    df_events = query("""
        SELECT se.timestamp,
               s.shipment_id,
               se.event_type    AS stage,
               s.carrier_id,
               s.transport_mode AS mode,
               s.origin,
               s.destination,
               s.quoted_cost
        FROM   logistics.shipment_events se
        JOIN   logistics.shipments s ON s.shipment_id = se.shipment_id
        ORDER  BY se.timestamp DESC
        LIMIT  10
    """)
    if not df_events.empty:
        st.dataframe(df_events, use_container_width=True, hide_index=True)
    else:
        st.info("No events yet — start the shipment generator.")


# ===========================================================================
# PAGE 2 — Carrier Intelligence
# ===========================================================================
elif page == PAGES[1]:
    st.title("🏢 Carrier Intelligence")

    df_sc = query("""
        SELECT carrier_name,
               total_shipments,
               ROUND(cost_accuracy_pct::NUMERIC, 2)  AS cost_accuracy_pct,
               ROUND(on_time_pct::NUMERIC, 2)        AS on_time_pct,
               ROUND(avg_transit_days::NUMERIC, 2)   AS avg_transit_days,
               ROUND(composite_score::NUMERIC, 2)    AS composite_score
        FROM   logistics.carrier_scorecards
        ORDER  BY composite_score DESC
    """)

    st.subheader("Carrier Scorecards")
    if not df_sc.empty:
        # Colour composite_score column green→red
        styled = df_sc.style.background_gradient(
            subset=["composite_score"], cmap="RdYlGn", vmin=0, vmax=100
        ).background_gradient(
            subset=["cost_accuracy_pct"], cmap="Greens", vmin=0, vmax=100
        ).format(precision=2)
        st.dataframe(styled, use_container_width=True, hide_index=True)
    else:
        st.info("No scorecard data yet — scorer runs every 60 s after the stream processor starts.")

    st.divider()
    col_l, col_r = st.columns(2)

    with col_l:
        st.subheader("Composite Score by Carrier")
        if not df_sc.empty:
            fig = px.bar(
                df_sc, x="carrier_name", y="composite_score",
                color="composite_score",
                color_continuous_scale="RdYlGn",
                range_color=[0, 100],
                template="plotly_dark",
                labels={"composite_score": "Score (0–100)", "carrier_name": "Carrier"},
                text_auto=".1f",
            )
            fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG, coloraxis_showscale=False)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No data yet.")

    with col_r:
        st.subheader("Cost Accuracy vs On-Time Rate")
        if not df_sc.empty and len(df_sc) > 1:
            fig = px.scatter(
                df_sc,
                x="cost_accuracy_pct", y="on_time_pct",
                size="total_shipments", color="carrier_name",
                template="plotly_dark", size_max=50,
                labels={
                    "cost_accuracy_pct": "Cost Accuracy %",
                    "on_time_pct": "On-Time %",
                },
                hover_name="carrier_name",
            )
            fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Need ≥ 2 carriers with data for this chart.")

    # Cost trend per carrier from raw shipments
    st.subheader("Average Cost Variance by Carrier")
    df_variance = query("""
        SELECT carrier_id,
               COUNT(*)                        AS shipments,
               ROUND(AVG(variance_pct)::NUMERIC, 2) AS avg_variance_pct,
               ROUND(AVG(quoted_cost)::NUMERIC, 2)  AS avg_quoted,
               ROUND(AVG(actual_cost)::NUMERIC, 2)  AS avg_actual
        FROM   logistics.shipments
        WHERE  current_stage = 'delivered'
        GROUP  BY carrier_id
        ORDER  BY avg_variance_pct DESC
    """)
    if not df_variance.empty:
        st.dataframe(df_variance, use_container_width=True, hide_index=True)
    else:
        st.info("No delivered shipments yet.")


# ===========================================================================
# PAGE 3 — Route Optimization
# ===========================================================================
elif page == PAGES[2]:
    st.title("🗺️ Route Optimization")

    df_recs = query("""
        SELECT corridor,
               current_carrier,
               ROUND(current_cost::NUMERIC, 2)      AS current_cost,
               recommended_carrier,
               ROUND(recommended_cost::NUMERIC, 2)  AS recommended_cost,
               ROUND(savings_pct::NUMERIC, 2)        AS savings_pct,
               transport_mode,
               created_at
        FROM   logistics.route_recommendations
        ORDER  BY savings_pct DESC, created_at DESC
    """)

    # Deduplicate to latest recommendation per corridor
    if not df_recs.empty:
        df_recs = df_recs.drop_duplicates(subset=["corridor"], keep="first")
        total_savings_usd = float(
            (df_recs["current_cost"] - df_recs["recommended_cost"]).sum()
        )
        avg_savings_pct = float(df_recs["savings_pct"].mean())
        c1, c2, c3 = st.columns(3)
        c1.metric("Addressable Savings / Cycle", f"${total_savings_usd:,.2f}")
        c2.metric("Avg Savings %", f"{avg_savings_pct:.1f}%")
        c3.metric("Corridors Analysed", f"{len(df_recs)}")
    else:
        st.info("No recommendations yet — scorer generates these every 60 s after the stream processor starts.")

    st.subheader("Route Recommendations (latest per corridor)")
    if not df_recs.empty:
        st.dataframe(
            df_recs.drop(columns=["created_at"]),
            use_container_width=True, hide_index=True,
        )

    st.divider()
    col_l, col_r = st.columns(2)

    with col_l:
        st.subheader("Savings % by Corridor")
        if not df_recs.empty:
            fig = px.bar(
                df_recs.sort_values("savings_pct"),
                x="savings_pct", y="corridor",
                orientation="h",
                color="transport_mode",
                template="plotly_dark",
                labels={"savings_pct": "Savings %", "corridor": "Corridor"},
                text_auto=".1f",
            )
            fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
            st.plotly_chart(fig, use_container_width=True)

    with col_r:
        st.subheader("Current vs Recommended Cost")
        if not df_recs.empty:
            fig = go.Figure()
            fig.add_trace(go.Bar(
                name="Current", x=df_recs["corridor"], y=df_recs["current_cost"],
                marker_color="#ef553b",
            ))
            fig.add_trace(go.Bar(
                name="Recommended", x=df_recs["corridor"], y=df_recs["recommended_cost"],
                marker_color="#00cc96",
            ))
            fig.update_layout(
                barmode="group", template="plotly_dark",
                paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG,
                yaxis_title="Cost per 500 kg (USD)",
                xaxis_title="Corridor",
            )
            st.plotly_chart(fig, use_container_width=True)


# ===========================================================================
# PAGE 4 — Cost Anomalies
# ===========================================================================
elif page == PAGES[3]:
    st.title("🚨 Cost Anomalies")

    anomaly_count = scalar("SELECT COUNT(*) FROM logistics.cost_anomalies")
    total_excess = scalar(
        "SELECT COALESCE(SUM(actual_cost - quoted_cost), 0) FROM logistics.cost_anomalies"
    )
    avg_variance = scalar(
        "SELECT COALESCE(AVG(variance_pct), 0) FROM logistics.cost_anomalies"
    )

    c1, c2, c3 = st.columns(3)
    c1.metric("Anomalies Detected", f"{int(anomaly_count):,}")
    c2.metric("Total Excess Spend", f"${float(total_excess):,.2f}")
    c3.metric("Avg Anomaly Variance", f"{float(avg_variance):.1f}%")

    df_anom = query("""
        SELECT ca.detected_at,
               ca.shipment_id,
               ca.carrier_id,
               ROUND(ca.quoted_cost::NUMERIC, 2)  AS quoted_cost,
               ROUND(ca.actual_cost::NUMERIC, 2)  AS actual_cost,
               ROUND(ca.variance_pct::NUMERIC, 2) AS variance_pct
        FROM   logistics.cost_anomalies ca
        ORDER  BY ca.detected_at DESC
        LIMIT  200
    """)

    st.divider()
    col_l, col_r = st.columns(2)

    with col_l:
        st.subheader("Anomalies by Carrier")
        if not df_anom.empty:
            df_by_c = (
                df_anom.groupby("carrier_id")
                .agg(count=("shipment_id", "size"), avg_variance=("variance_pct", "mean"))
                .reset_index()
                .sort_values("count", ascending=False)
            )
            fig = px.bar(
                df_by_c, x="carrier_id", y="count",
                color="avg_variance", color_continuous_scale="Reds",
                template="plotly_dark",
                labels={"count": "Anomaly Count", "carrier_id": "Carrier"},
                text_auto=True,
            )
            fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No anomalies detected yet.")

    with col_r:
        st.subheader("Variance % Distribution")
        if not df_anom.empty:
            fig = px.histogram(
                df_anom, x="variance_pct", nbins=25,
                template="plotly_dark",
                labels={"variance_pct": "Variance % (actual vs quoted)"},
                color_discrete_sequence=["#ef553b"],
            )
            fig.add_vline(x=15, line_dash="dash", line_color="yellow",
                          annotation_text="Anomaly threshold (15%)")
            fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No anomaly data yet.")

    st.subheader("Anomaly Details (last 200)")
    if not df_anom.empty:
        st.dataframe(df_anom, use_container_width=True, hide_index=True)
    else:
        st.info("Anomalies appear when actual cost exceeds quoted cost by more than 15 %.")
