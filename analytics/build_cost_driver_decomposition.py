"""
Generates analytics/cost_driver_decomposition.ipynb

Run:
    pip install nbformat pandas plotly psycopg
    python build_cost_driver_decomposition.py
"""
import os
import nbformat

NB_PATH = os.path.join(os.path.dirname(__file__), "cost_driver_decomposition.ipynb")

SETUP = '''\
import psycopg
import psycopg.rows
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import plotly.io as pio

pio.templates.default = "plotly_dark"
CHART_BG = "#1a1f2e"

conn = psycopg.connect(
    host="localhost", port=5432, dbname="logistics_platform",
    user="postgres", password="postgres123", autocommit=True,
)
conn.execute("SET search_path TO logistics, public")
print("Connected to logistics_platform")
'''

LOAD_COST_COMPONENTS = '''\
# Extract cost components from shipment_events.cost_component_snapshot (JSONB)
with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
    cur.execute("""
        SELECT
            s.transport_mode,
            s.corridor,
            date_trunc(\'month\', s.created_at)                          AS month,
            AVG((se.cost_component_snapshot->>\'base_rate\')::NUMERIC)       AS base_rate,
            AVG((se.cost_component_snapshot->>\'fuel_surcharge\')::NUMERIC)  AS fuel_surcharge,
            AVG((se.cost_component_snapshot->>\'weight_premium\')::NUMERIC)  AS weight_premium,
            AVG((se.cost_component_snapshot->>\'customs_fee\')::NUMERIC)     AS customs_fee,
            AVG((se.cost_component_snapshot->>\'insurance\')::NUMERIC)       AS insurance,
            COUNT(*)                                                      AS shipments
        FROM   logistics.shipment_events se
        JOIN   logistics.shipments s ON s.shipment_id = se.shipment_id
        WHERE  se.event_type = \'booked\'
          AND  se.cost_component_snapshot IS NOT NULL
        GROUP  BY s.transport_mode, s.corridor, month
        ORDER  BY month, s.transport_mode
    """)
    rows = cur.fetchall()

df = pd.DataFrame(rows)
for col in ["base_rate", "fuel_surcharge", "weight_premium", "customs_fee", "insurance"]:
    if col in df.columns:
        df[col] = df[col].astype(float)

print(f"Loaded {len(df)} rows across {df['transport_mode'].nunique() if not df.empty else 0} modes")
df.head()
'''

WATERFALL = '''\
# Waterfall chart: average cost decomposition across all shipments
if not df.empty:
    components = ["base_rate", "fuel_surcharge", "weight_premium", "customs_fee", "insurance"]
    means = {c: df[c].mean() for c in components if c in df.columns}
    total = sum(means.values())

    labels = list(means.keys()) + ["Total"]
    values = list(means.values())

    fig = go.Figure(go.Waterfall(
        name="Cost breakdown",
        orientation="v",
        measure=["relative"] * len(means) + ["total"],
        x=labels,
        y=values + [None],
        text=[f"${v:,.0f}" for v in values] + [f"${total:,.0f}"],
        textposition="outside",
        connector={"line": {"color": "#636363"}},
    ))
    fig.update_layout(
        title="Average Cost Component Waterfall (per shipment)",
        template="plotly_dark",
        paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG,
        yaxis_title="USD",
    )
    fig.show()
else:
    print("No data yet — run the shipment generator first.")
'''

COST_BY_MODE = '''\
# Cost by transport mode — stacked component bars
if not df.empty:
    components = ["base_rate", "fuel_surcharge", "weight_premium", "customs_fee", "insurance"]
    df_mode = df.groupby("transport_mode")[[c for c in components if c in df.columns]].mean().reset_index()
    df_melted = df_mode.melt(id_vars="transport_mode", var_name="component", value_name="avg_cost")

    fig = px.bar(
        df_melted, x="transport_mode", y="avg_cost", color="component",
        barmode="stack", template="plotly_dark",
        title="Average Cost by Transport Mode (stacked components)",
        labels={"avg_cost": "Avg Cost (USD)", "transport_mode": "Mode"},
        color_discrete_sequence=px.colors.qualitative.Bold,
    )
    fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
    fig.show()
'''

COST_BY_CORRIDOR = '''\
# Cost by corridor
if not df.empty:
    df_corr = df.groupby("corridor")[["base_rate", "fuel_surcharge", "weight_premium",
                                       "customs_fee", "insurance"]].mean()
    df_corr["total"] = df_corr.sum(axis=1)
    df_corr = df_corr.sort_values("total", ascending=False).reset_index()

    fig = px.bar(
        df_corr, x="corridor", y="total",
        color="total", color_continuous_scale="Teal",
        template="plotly_dark",
        title="Average Total Cost by Corridor",
        labels={"total": "Avg Total Cost (USD)", "corridor": "Corridor"},
        text_auto="$.0f",
    )
    fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG, coloraxis_showscale=False)
    fig.show()
'''

MONTHLY_TREND = '''\
# Monthly cost trend
if not df.empty and "month" in df.columns:
    df["month"] = pd.to_datetime(df["month"])
    df_monthly = df.groupby("month")[[
        "base_rate", "fuel_surcharge", "weight_premium", "customs_fee", "insurance"
    ]].sum().reset_index()
    df_monthly["total"] = df_monthly[["base_rate", "fuel_surcharge",
                                       "weight_premium", "customs_fee", "insurance"]].sum(axis=1)

    fig = px.line(
        df_monthly, x="month", y="total",
        template="plotly_dark",
        title="Monthly Total Cost Trend",
        labels={"total": "Total Cost (USD)", "month": "Month"},
        markers=True,
    )
    fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
    fig.show()

conn.close()
print("Done.")
'''


def build():
    nb = nbformat.v4.new_notebook()
    nb.metadata = {
        "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
        "language_info": {"name": "python", "version": "3.11.0"},
    }
    nb.cells = [
        nbformat.v4.new_markdown_cell(
            "# Cost Driver Decomposition\n\n"
            "Breaks total logistics cost into its components: "
            "`base_rate`, `fuel_surcharge`, `weight_premium`, `customs_fee`, `insurance`. "
            "Analyses how each component varies by transport mode, corridor, and over time."
        ),
        nbformat.v4.new_code_cell(SETUP),
        nbformat.v4.new_markdown_cell("## Load cost component data"),
        nbformat.v4.new_code_cell(LOAD_COST_COMPONENTS),
        nbformat.v4.new_markdown_cell("## Waterfall: average cost breakdown"),
        nbformat.v4.new_code_cell(WATERFALL),
        nbformat.v4.new_markdown_cell("## Cost by transport mode"),
        nbformat.v4.new_code_cell(COST_BY_MODE),
        nbformat.v4.new_markdown_cell("## Cost by corridor"),
        nbformat.v4.new_code_cell(COST_BY_CORRIDOR),
        nbformat.v4.new_markdown_cell("## Monthly cost trend"),
        nbformat.v4.new_code_cell(MONTHLY_TREND),
    ]
    with open(NB_PATH, "w", encoding="utf-8") as f:
        nbformat.write(nb, f)
    print(f"Written: {NB_PATH}")


if __name__ == "__main__":
    build()
