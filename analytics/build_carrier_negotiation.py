"""
Generates analytics/carrier_negotiation.ipynb

Run:
    pip install nbformat pandas plotly psycopg
    python build_carrier_negotiation.py
"""
import os
import nbformat

NB_PATH = os.path.join(os.path.dirname(__file__), "carrier_negotiation.ipynb")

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

LOAD_SCORECARDS = '''\
with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
    cur.execute("""
        SELECT carrier_id, carrier_name, total_shipments,
               cost_accuracy_pct, on_time_pct, avg_transit_days,
               cost_trend, composite_score, last_updated
        FROM   logistics.carrier_scorecards
        ORDER  BY composite_score DESC
    """)
    sc_rows = cur.fetchall()

df_sc = pd.DataFrame(sc_rows)
for col in ["cost_accuracy_pct", "on_time_pct", "avg_transit_days", "cost_trend", "composite_score"]:
    if col in df_sc.columns:
        df_sc[col] = pd.to_numeric(df_sc[col], errors="coerce")

print(f"Loaded {len(df_sc)} carrier scorecards")
df_sc
'''

RANKING = '''\
# Carrier ranking by composite score
if not df_sc.empty:
    df_rank = df_sc[df_sc["total_shipments"] > 0].sort_values("composite_score", ascending=True)

    fig = px.bar(
        df_rank, x="composite_score", y="carrier_name",
        orientation="h",
        color="composite_score", color_continuous_scale="RdYlGn", range_color=[0, 100],
        template="plotly_dark",
        title="Carrier Ranking by Composite Score",
        labels={"composite_score": "Composite Score (0–100)", "carrier_name": "Carrier"},
        text_auto=".1f",
    )
    fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG, coloraxis_showscale=False)
    fig.show()
else:
    print("No scorecard data yet.")
'''

COST_ACCURACY = '''\
# Cost accuracy analysis
if not df_sc.empty:
    df_active = df_sc[df_sc["total_shipments"] > 0].copy()

    fig = go.Figure()
    for _, row in df_active.iterrows():
        fig.add_trace(go.Bar(
            name=row["carrier_name"],
            x=["Cost Accuracy %", "On-Time %"],
            y=[row["cost_accuracy_pct"], row["on_time_pct"]],
        ))

    fig.update_layout(
        barmode="group", template="plotly_dark",
        title="Cost Accuracy vs On-Time Rate by Carrier",
        paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG,
        yaxis_title="Percentage (%)", yaxis_range=[0, 110],
    )
    fig.show()
'''

COST_TREND = '''\
# Carriers trending upward in cost (positive cost_trend = costs rising above quote)
with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
    cur.execute("""
        SELECT carrier_id,
               date_trunc(\'hour\', created_at) AS hour,
               AVG(COALESCE(variance_pct, 0))  AS avg_variance_pct,
               COUNT(*)                         AS shipments
        FROM   logistics.shipments
        WHERE  current_stage = \'delivered\'
        GROUP  BY carrier_id, hour
        ORDER  BY hour
    """)
    trend_rows = cur.fetchall()

df_trend = pd.DataFrame(trend_rows)
if not df_trend.empty:
    df_trend["avg_variance_pct"] = pd.to_numeric(df_trend["avg_variance_pct"], errors="coerce")
    df_trend["hour"] = pd.to_datetime(df_trend["hour"])

    fig = px.line(
        df_trend, x="hour", y="avg_variance_pct", color="carrier_id",
        template="plotly_dark",
        title="Cost Variance Trend by Carrier (positive = charging above quote)",
        labels={"avg_variance_pct": "Avg Variance %", "hour": "Time", "carrier_id": "Carrier"},
        markers=True,
    )
    fig.add_hline(y=0, line_dash="dash", line_color="white", opacity=0.4)
    fig.add_hline(y=15, line_dash="dot", line_color="red",
                  annotation_text="Anomaly threshold (15%)")
    fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
    fig.show()
else:
    print("No delivered shipments yet.")
'''

SCORECARD_VIZ = '''\
# One-page carrier scorecard: radar / spider chart
if not df_sc.empty:
    df_active = df_sc[df_sc["total_shipments"] > 0].copy()

    categories = ["Cost Accuracy", "On-Time", "Composite Score"]

    fig = go.Figure()
    for _, row in df_active.iterrows():
        fig.add_trace(go.Scatterpolar(
            r=[row["cost_accuracy_pct"], row["on_time_pct"], row["composite_score"]],
            theta=categories,
            fill="toself",
            name=row["carrier_name"],
        ))

    fig.update_layout(
        polar=dict(radialaxis=dict(visible=True, range=[0, 100])),
        showlegend=True,
        template="plotly_dark",
        title="Carrier Scorecard Radar",
        paper_bgcolor=CHART_BG,
    )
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
            "# Carrier Negotiation Analysis\n\n"
            "Ranks carriers by composite scorecard, analyses cost accuracy and on-time delivery, "
            "identifies carriers with rising cost trends — providing data for contract renegotiation."
        ),
        nbformat.v4.new_code_cell(SETUP),
        nbformat.v4.new_markdown_cell("## Load carrier scorecards"),
        nbformat.v4.new_code_cell(LOAD_SCORECARDS),
        nbformat.v4.new_markdown_cell("## Carrier ranking by composite score"),
        nbformat.v4.new_code_cell(RANKING),
        nbformat.v4.new_markdown_cell("## Cost accuracy vs on-time rate"),
        nbformat.v4.new_code_cell(COST_ACCURACY),
        nbformat.v4.new_markdown_cell("## Cost trend per carrier (variance over time)"),
        nbformat.v4.new_code_cell(COST_TREND),
        nbformat.v4.new_markdown_cell("## One-page carrier scorecard radar"),
        nbformat.v4.new_code_cell(SCORECARD_VIZ),
    ]
    with open(NB_PATH, "w", encoding="utf-8") as f:
        nbformat.write(nb, f)
    print(f"Written: {NB_PATH}")


if __name__ == "__main__":
    build()
