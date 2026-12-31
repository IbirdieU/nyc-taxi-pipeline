"""Draw the schema diagrams in docs/diagrams/ with Graphviz.

Lines connect the exact columns that join (FK column -> PK column), which Mermaid ER
diagrams cannot do. Run from the repo root after changing a table:

    python docs/diagrams/make_diagrams.py      # needs the Graphviz `dot` command

Writes <name>.dot (source) and <name>.png next to this script.
"""
from __future__ import annotations

import subprocess
from pathlib import Path

OUT = Path(__file__).resolve().parent

HEADER = {"gold": "#1F4E79", "control": "#5B3A7A"}
FONT = "Helvetica"

# Column lists match the tables in Unity Catalog (see docs/data_catalog.md).
FACT_FULL = [
    ("trip_id", "bigint", "PK"), ("pickup_date_key", "int", "FK"), ("pu_location_id", "int", "FK"),
    ("do_location_id", "int", "FK"), ("vendor_id", "int", ""), ("ratecode_id", "int", ""),
    ("payment_type", "int", ""), ("payment_type_name", "string", ""),
    ("pickup_datetime", "timestamp", ""), ("dropoff_datetime", "timestamp", ""),
    ("duration_min", "double", ""), ("passenger_count", "int", ""),
    ("trip_distance", "decimal(10,2)", ""), ("fare_amount", "decimal(10,2)", ""),
    ("extra", "decimal(10,2)", ""), ("mta_tax", "decimal(10,2)", ""), ("tip_amount", "decimal(10,2)", ""),
    ("tolls_amount", "decimal(10,2)", ""), ("improvement_surcharge", "decimal(10,2)", ""),
    ("congestion_surcharge", "decimal(10,2)", ""), ("airport_fee", "decimal(10,2)", ""),
    ("cbd_congestion_fee", "decimal(10,2)", ""), ("total_amount", "decimal(10,2)", ""),
    ("is_reversal", "boolean", ""), ("source_updated_at", "timestamp", ""),
    ("_batch_id", "string", ""), ("_gold_loaded_at", "timestamp", ""),
]
DIM_DATE_FULL = [
    ("date_key", "int", "PK"), ("date", "date", ""), ("year", "int", ""), ("quarter", "int", ""),
    ("month", "int", ""), ("month_name", "string", ""), ("day_of_month", "int", ""),
    ("day_of_week", "int", ""), ("day_name", "string", ""), ("week_of_year", "int", ""),
    ("is_weekend", "boolean", ""),
]
DIM_ZONE_FULL = [
    ("location_id", "int", "PK"), ("borough", "string", ""), ("zone", "string", ""),
    ("service_zone", "string", ""), ("is_unknown", "boolean", ""),
]
DAILY_FULL = [
    ("date_key", "int", "PK, FK"), ("date", "date", ""), ("day_name", "string", ""),
    ("is_weekend", "boolean", ""), ("trips", "bigint", ""), ("reversals", "bigint", ""),
    ("passengers", "bigint", ""), ("avg_distance_mi", "decimal(11,2)", ""),
    ("avg_duration_min", "double", ""), ("net_revenue", "decimal(20,2)", ""),
    ("reversal_amount", "decimal(20,2)", ""), ("tips", "decimal(20,2)", ""),
    ("avg_revenue_per_trip", "decimal(21,2)", ""),
]
ZONE_REV_FULL = [
    ("month_key", "int", "PK"), ("pu_location_id", "int", "PK, FK"), ("borough", "string", ""),
    ("zone", "string", ""), ("service_zone", "string", ""), ("is_unknown", "boolean", ""),
    ("trips", "bigint", ""), ("reversals", "bigint", ""), ("net_revenue", "decimal(20,2)", ""),
    ("reversal_amount", "decimal(20,2)", ""), ("tips", "decimal(20,2)", ""),
    ("avg_revenue_per_trip", "decimal(21,2)", ""), ("revenue_share", "decimal(27,6)", ""),
    ("revenue_rank", "int", ""),
]


def pick(cols, names):
    """Keep only the named columns, in table order (compact README diagram)."""
    return [c for c in cols if c[0] in names]


def table(name, cols, kind):
    """One HTML-like Graphviz node: header row, then one row per column.

    Each row has two ports: <col>_in on the left cell (lines arrive there) and <col>_out on
    the right cell (lines leave there), so a line never crosses its own table.
    """
    rows = [f'<TR><TD COLSPAN="3" BGCOLOR="{HEADER[kind]}" ALIGN="CENTER">'
            f'<FONT COLOR="white"><B>{name}</B></FONT></TD></TR>']
    for col, typ, key in cols:
        weight = ("<B>", "</B>") if key else ("", "")
        rows.append(
            f'<TR><TD PORT="{col}_in" ALIGN="LEFT">{weight[0]}{col}{weight[1]}</TD>'
            f'<TD ALIGN="LEFT"><FONT COLOR="#555555">{typ}</FONT></TD>'
            + (f'<TD PORT="{col}_out" ALIGN="LEFT"><FONT COLOR="#1F4E79"><B>{key}</B></FONT></TD></TR>'
               if key else f'<TD PORT="{col}_out"></TD></TR>'))
    label = ('<<TABLE BORDER="1" CELLBORDER="0" CELLSPACING="0" CELLPADDING="5" '
             'COLOR="#7F8C9A" BGCOLOR="white">' + "".join(rows) + "</TABLE>>")
    return f'  "{name}" [label={label}];'


def edge(src, src_col, dst, dst_col, tail, head, label=""):
    """Column-to-column line with crow's-foot ends: teetee = exactly one, teeodot = zero or one,
    crowodot = zero or many (the shape nearest the table is the maximum, the outer one the minimum)."""
    lab = f', label="{label}"' if label else ""
    return (f'  "{src}":"{src_col}_out":e -> "{dst}":"{dst_col}_in":w '
            f'[dir=both, arrowtail={tail}, arrowhead={head}{lab}];')


def graph(body, title):
    return "\n".join([
        "digraph G {",
        f'  graph [rankdir=LR, bgcolor="white", nodesep=0.5, ranksep=1.3, pad=0.3, '
        f'fontname="{FONT}", label="{title}", labelloc=t, fontsize=16];',
        f'  node [shape=plain, fontname="{FONT}", fontsize=11];',
        f'  edge [color="#4A6785", penwidth=1.3, fontname="{FONT}", fontsize=10, fontcolor="#4A6785"];',
        *body,
        "}",
    ])


def gold(fact, dim_date, dim_zone, daily, zone_rev, title):
    return graph([
        table("fact_trips", fact, "gold"),
        table("dim_date", dim_date, "gold"),
        table("dim_zone", dim_zone, "gold"),
        table("daily_trip_summary", daily, "gold"),
        table("zone_revenue", zone_rev, "gold"),
        "  { rank=same; dim_date; dim_zone; }",
        "  { rank=same; daily_trip_summary; zone_revenue; }",
        # A trip has exactly one date / zone; a date or zone has zero or many trips
        # (most dim_date days and some zones have no trips at all).
        edge("fact_trips", "pickup_date_key", "dim_date", "date_key", "crowodot", "teetee"),
        edge("fact_trips", "pu_location_id", "dim_zone", "location_id", "crowodot", "teetee"),
        edge("fact_trips", "do_location_id", "dim_zone", "location_id", "crowodot", "teetee"),
        # one date / zone -> zero or one summary row per date; zero or many per zone (one per month)
        edge("dim_date", "date_key", "daily_trip_summary", "date_key", "teetee", "teeodot"),
        edge("dim_zone", "location_id", "zone_revenue", "pu_location_id", "teetee", "crowodot"),
    ], title)


def control():
    return graph([
        table("table_config", [
            ("table_name", "string", "PK"), ("source_schema", "string", ""), ("source_table", "string", ""),
            ("load_type", "string", ""), ("primary_key", "string", ""), ("watermark_column", "string", ""),
            ("bronze_table", "string", ""), ("silver_table", "string", ""), ("active", "boolean", ""),
            ("updated_at", "timestamp", "")], "control"),
        table("table_watermarks", [
            ("table_name", "string", "PK, FK"), ("last_watermark", "timestamp", ""),
            ("last_batch_id", "string", ""), ("updated_at", "timestamp", "")], "control"),
        table("pipeline_runs", [
            ("batch_id", "string", "PK"), ("table_name", "string", "PK, FK*"), ("layer", "string", "PK"),
            ("status", "string", ""), ("rows_read", "bigint", ""), ("rows_written", "bigint", ""),
            ("rows_rejected", "bigint", ""), ("rows_warned", "bigint", ""),
            ("watermark_from", "timestamp", ""), ("watermark_to", "timestamp", ""),
            ("error_message", "string", ""), ("start_time", "timestamp", ""),
            ("end_time", "timestamp", "")], "control"),
        "  { rank=same; table_watermarks; pipeline_runs; }",
        edge("table_config", "table_name", "table_watermarks", "table_name", "teetee", "teeodot",
             "incremental tables only"),
        edge("table_config", "table_name", "pipeline_runs", "table_name", "teetee", "crowodot",
             "* bronze, silver, commit rows"),
    ], "Control tables")


def render(name, dot_text):
    dot_file = OUT / f"{name}.dot"
    dot_file.write_text(dot_text, encoding="utf-8")
    subprocess.run(["dot", "-Tpng", "-Gdpi=150", str(dot_file), "-o", str(OUT / f"{name}.png")], check=True)
    print("wrote", OUT / f"{name}.png")


if __name__ == "__main__":
    render("gold_star_schema", gold(
        pick(FACT_FULL, {"trip_id", "pickup_date_key", "pu_location_id", "do_location_id",
                         "payment_type_name", "total_amount", "is_reversal", "source_updated_at"}),
        pick(DIM_DATE_FULL, {"date_key", "date", "day_of_week", "is_weekend"}),
        pick(DIM_ZONE_FULL, {"location_id", "borough", "zone", "is_unknown"}),
        pick(DAILY_FULL, {"date_key", "trips", "net_revenue", "avg_revenue_per_trip"}),
        pick(ZONE_REV_FULL, {"month_key", "pu_location_id", "trips", "net_revenue",
                             "revenue_share", "revenue_rank"}),
        "Gold star schema (key columns)"))
    render("gold_schema_full", gold(FACT_FULL, DIM_DATE_FULL, DIM_ZONE_FULL, DAILY_FULL, ZONE_REV_FULL,
                                    "Gold layer: all columns"))
    render("control_schema", control())
