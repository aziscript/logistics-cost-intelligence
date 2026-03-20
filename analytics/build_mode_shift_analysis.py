"""
Generates analytics/mode_shift_analysis.ipynb

Run:
    pip install nbformat pandas plotly psycopg
    python build_mode_shift_analysis.py
"""
import os
import nbformat

NB_PATH = os.path.join(os.path.dirname(__file__), "mode_shift_analysis.ipynb")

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

LOAD_RATE_CARDS = '''\
# Load rate cards to compute theoretical cost of mode switching
with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
    cur.execute("""
        SELECT crc.carrier_id, crc.transport_mode,
               crc.base_rate, crc.fuel_surcharge_pct,
               crc.transit_min_days, crc.transit_max_days,
               c.carrier_name
        FROM   logistics.carrier_rate_cards crc
        JOIN   logistics.carriers c ON c.carrier_id = crc.carrier_id
    """)
    rate_rows = cur.fetchall()

df_rates = pd.DataFrame(rate_rows)
for col in ["base_rate", "fuel_surcharge_pct", "transit_min_days", "transit_max_days"]:
    df_rates[col] = pd.to_numeric(df_rates[col], errors="coerce")

# Compute cost at standard weight (500 kg) for each carrier/mode
std_weight = 500.0
df_rates["base"]           = df_rates["base_rate"] * std_weight
df_rates["fuel"]           = df_rates["base"] * df_rates["fuel_surcharge_pct"]
df_rates["weight_premium"] = df_rates["base"] * 0.04
df_rates["customs"]        = df_rates["base"] * 0.03
df_rates["insurance"]      = df_rates["base"] * 0.01
df_rates["total_cost"]     = df_rates[["base", "fuel", "weight_premium", "customs", "insurance"]].sum(axis=1)
df_rates["avg_transit_days"] = (df_rates["transit_min_days"] + df_rates["transit_max_days"]) / 2

print(f"Rate cards loaded: {len(df_rates)} carrier/mode combinations")
df_rates[["carrier_name", "transport_mode", "total_cost", "avg_transit_days"]]
'''

COST_VS_TRANSIT = '''\
# Cost vs transit time scatter — the fundamental mode tradeoff
fig = px.scatter(
    df_rates, x="avg_transit_days", y="total_cost",
    color="transport_mode", symbol="transport_mode",
    size="total_cost", size_max=30,
    hover_name="carrier_name",
    template="plotly_dark",
    title="Cost vs Transit Time Tradeoff by Mode (500 kg standard shipment)",
    labels={
        "avg_transit_days": "Avg Transit Days",
        "total_cost": "Total Cost (USD)",
        "transport_mode": "Mode",
    },
)
fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
fig.show()
'''

MODE_SHIFT_MATRIX = '''\
# For each corridor, compute potential savings of switching from most expensive to cheapest mode
corridors = [
    ("LOS-RTM", ["sea", "air"]),
    ("LOS-PVG", ["sea", "air"]),
    ("NBO-DXB", ["air", "sea"]),
    ("ACC-HAM", ["sea", "air"]),
    ("DKR-JFK", ["sea", "air"]),
    ("ABJ-SIN", ["sea", "air"]),
    ("DLA-BOM", ["sea", "air"]),
    ("KAN-BSB", ["air", "sea"]),
]

records = []
for corridor_id, modes in corridors:
    df_opts = df_rates[df_rates["transport_mode"].isin(modes)].copy()
    if df_opts.empty:
        continue
    best  = df_opts.nsmallest(1, "total_cost").iloc[0]
    worst = df_opts.nlargest(1,  "total_cost").iloc[0]

    if best["transport_mode"] != worst["transport_mode"]:
        saving = worst["total_cost"] - best["total_cost"]
        saving_pct = saving / worst["total_cost"] * 100
        records.append({
            "corridor":         corridor_id,
            "current_mode":     worst["transport_mode"],
            "current_carrier":  worst["carrier_name"],
            "current_cost":     round(worst["total_cost"], 2),
            "opt_mode":         best["transport_mode"],
            "opt_carrier":      best["carrier_name"],
            "opt_cost":         round(best["total_cost"], 2),
            "saving_usd":       round(saving, 2),
            "saving_pct":       round(saving_pct, 1),
            "transit_delta":    round(best["avg_transit_days"] - worst["avg_transit_days"], 1),
        })

df_matrix = pd.DataFrame(records)
print(f"Mode shift analysis: {len(df_matrix)} corridors with switching opportunity")
df_matrix
'''

MATRIX_VIZ = '''\
# Mode shift recommendation matrix — savings vs transit penalty
if not df_matrix.empty:
    df_matrix["transit_label"] = df_matrix["transit_delta"].apply(
        lambda x: f"+{x:.0f}d slower" if x > 0 else f"{abs(x):.0f}d faster"
    )
    fig = px.scatter(
        df_matrix,
        x="transit_delta", y="saving_pct",
        size="saving_usd", color="opt_mode",
        hover_name="corridor",
        hover_data={"saving_usd": ":,.0f", "current_mode": True, "opt_mode": True},
        template="plotly_dark",
        title="Mode Shift: Savings % vs Transit Day Penalty",
        labels={
            "transit_delta": "Transit Change (days, positive = slower)",
            "saving_pct":    "Savings %",
        },
        size_max=40,
    )
    fig.add_vline(x=0, line_dash="dash", line_color="white", opacity=0.3)
    fig.add_hline(y=0, line_dash="dash", line_color="white", opacity=0.3)
    fig.update_layout(paper_bgcolor=CHART_BG, plot_bgcolor=CHART_BG)
    fig.show()
'''

SAVINGS_BAR = '''\
# Savings by corridor (horizontal bar)
if not df_matrix.empty:
    df_sorted = df_matrix.sort_values("saving_pct", ascending=True)
    fig = px.bar(
        df_sorted,
        x="saving_pct", y="corridor",
        orientation="h",
        color="opt_mode",
        template="plotly_dark",
        title="Mode Switch Savings % by Corridor",
        labels={"saving_pct": "Savings %", "corridor": "Corridor"},
        text_auto=".1f",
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
            "# Mode Shift Analysis\n\n"
            "Identifies corridors where switching transport mode (e.g. air → sea) "
            "would reduce cost, and quantifies the transit-time penalty. "
            "Produces a recommendation matrix to guide procurement decisions."
        ),
        nbformat.v4.new_code_cell(SETUP),
        nbformat.v4.new_markdown_cell("## Load rate cards and compute per-mode costs"),
        nbformat.v4.new_code_cell(LOAD_RATE_CARDS),
        nbformat.v4.new_markdown_cell("## Cost vs transit time — the fundamental tradeoff"),
        nbformat.v4.new_code_cell(COST_VS_TRANSIT),
        nbformat.v4.new_markdown_cell("## Mode shift opportunity matrix"),
        nbformat.v4.new_code_cell(MODE_SHIFT_MATRIX),
        nbformat.v4.new_markdown_cell("## Savings vs transit penalty scatter"),
        nbformat.v4.new_code_cell(MATRIX_VIZ),
        nbformat.v4.new_markdown_cell("## Savings % by corridor"),
        nbformat.v4.new_code_cell(SAVINGS_BAR),
    ]
    with open(NB_PATH, "w", encoding="utf-8") as f:
        nbformat.write(nb, f)
    print(f"Written: {NB_PATH}")


if __name__ == "__main__":
    build()
