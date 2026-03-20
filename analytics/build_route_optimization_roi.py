"""
Generates analytics/route_optimization_roi.ipynb

Run:
    pip install nbformat pandas plotly psycopg
    python build_route_optimization_roi.py
"""
import os
import nbformat

NB_PATH = os.path.join(os.path.dirname(__file__), "route_optimization_roi.ipynb")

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

LOAD_SAVINGS = '''\
# Load shipments that had a cheaper alternative available at booking
with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
    cur.execute("""
        SELECT shipment_id,
               corridor,
               carrier_id                                        AS chosen_carrier,
               transport_mode                                    AS chosen_mode,
               quoted_cost,
               cheapest_alt_carrier,
               cheapest_alt_cost,
               COALESCE(actual_cost, quoted_cost)                AS realised_cost,
               COALESCE(quoted_cost - cheapest_alt_cost, 0)     AS savings_opportunity,
               created_at
        FROM   logistics.shipments
        WHERE  cheapest_alt_cost IS NOT NULL
          AND  cheapest_alt_cost < quoted_cost
        ORDER  BY created_at
    """)
    rows = cur.fetchall()

df = pd.DataFrame(rows)
for col in ["quoted_cost", "cheapest_alt_cost", "realised_cost", "savings_opportunity"]:
    if col in df.columns:
        df[col] = pd.to_numeric(df[col], errors="coerce")

print(f"Loaded {len(df)} shipments with a cheaper alternative available")
df.head()
'''

TOTAL_ADDRESSABLE = '''\
# Total addressable savings calculation
if not df.empty:
    total_paid       = df["realised_cost"].sum()
    total_alt        = df["cheapest_alt_cost"].sum()
    total_savings    = df["savings_opportunity"].sum()
    savings_pct      = (total_savings / total_paid * 100) if total_paid > 0 else 0

    print(f"Total paid (quoted/actual):          ${total_paid:>12,.2f}")
    print(f"Total if cheapest alt chosen:        ${total_alt:>12,.2f}")
    print(f"Addressable savings:                 ${total_savings:>12,.2f}  ({savings_pct:.1f}%)")

    fig = go.Figure(go.Indicator(
        mode="number+delta",
        value=total_savings,
        number={"prefix": "$", "valueformat": ",.0f"},
        delta={"reference": total_paid, "relative": True, "valueformat": ".1%",
               "prefix": "vs total spend: "},
        title={"text": "Total Addressable Savings (USD)"},
    ))
    fig.update_layout(template="plotly_dark", paper_bgcolor=CHART_BG)
    fig.show()
else:
    print("No comparison data yet — shipments with cheaper alternatives will appear here.")
'''

SAVINGS_BY_CORRIDOR = '''\
# Savings by corridor
if not df.empty:
    df_corr = df.groupby("corridor").agg(
        total_savings=("savings_opportunity", "sum"),
        shipments=("shipment_id", "count"),
        avg_savings_per_shipment=("savings_opportunity", "mean"),
    ).reset_index().sort_values("total_savings", ascending=False)

    fig = px.bar(
        df_corr, x="corridor", y="total_savings",
        color="avg_savings_per_shipment", color_continuous_scale="Teal",
        template="plotly_dark",
        title="Total Savings Opportunity by Corridor",
        labels={"total_savings": "Total Savings (USD)", "corridor": "Corridor"},
        text_auto="$.0f",
        hover_data=["shipments"],
    )
    fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
    fig.show()
'''

SAVINGS_BY_MODE = '''\
# Savings by transport mode
if not df.empty:
    df_mode = df.groupby("chosen_mode").agg(
        total_savings=("savings_opportunity", "sum"),
        shipments=("shipment_id", "count"),
    ).reset_index().sort_values("total_savings", ascending=False)

    fig = px.pie(
        df_mode, names="chosen_mode", values="total_savings",
        template="plotly_dark",
        title="Savings Opportunity Distribution by Current Transport Mode",
        hole=0.4,
    )
    fig.update_layout(paper_bgcolor=CHART_BG)
    fig.show()
'''

ROI_OVER_TIME = '''\
# Cumulative savings opportunity over time
if not df.empty and "created_at" in df.columns:
    df["created_at"] = pd.to_datetime(df["created_at"])
    df_sorted = df.sort_values("created_at").copy()
    df_sorted["cumulative_savings"] = df_sorted["savings_opportunity"].cumsum()

    fig = px.area(
        df_sorted, x="created_at", y="cumulative_savings",
        template="plotly_dark",
        title="Cumulative Savings Opportunity Over Time",
        labels={"cumulative_savings": "Cumulative Savings (USD)", "created_at": "Time"},
        color_discrete_sequence=["#00cc96"],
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
            "# Route Optimisation ROI\n\n"
            "Quantifies the savings the business would have realised if it had always selected "
            "the cheapest available carrier for each shipment. "
            "Breaks savings down by corridor and transport mode."
        ),
        nbformat.v4.new_code_cell(SETUP),
        nbformat.v4.new_markdown_cell("## Load shipments with cheaper alternatives"),
        nbformat.v4.new_code_cell(LOAD_SAVINGS),
        nbformat.v4.new_markdown_cell("## Total addressable savings"),
        nbformat.v4.new_code_cell(TOTAL_ADDRESSABLE),
        nbformat.v4.new_markdown_cell("## Savings by corridor"),
        nbformat.v4.new_code_cell(SAVINGS_BY_CORRIDOR),
        nbformat.v4.new_markdown_cell("## Savings by transport mode"),
        nbformat.v4.new_code_cell(SAVINGS_BY_MODE),
        nbformat.v4.new_markdown_cell("## Cumulative savings opportunity over time"),
        nbformat.v4.new_code_cell(ROI_OVER_TIME),
    ]
    with open(NB_PATH, "w", encoding="utf-8") as f:
        nbformat.write(nb, f)
    print(f"Written: {NB_PATH}")


if __name__ == "__main__":
    build()
