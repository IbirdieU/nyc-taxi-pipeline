# Databricks notebook source
# MAGIC %md
# MAGIC # Create / update the AI/BI dashboard (NYC-26)
# MAGIC
# MAGIC Defines the dashboard in code (Lakeview API of the Databricks SDK), like the Job in
# MAGIC `04_create_job`. Re-running this notebook **updates** the dashboard (matched by name and
# MAGIC folder) and publishes it again; it never creates a copy.
# MAGIC
# MAGIC | Page | Shows | Reads |
# MAGIC | --- | --- | --- |
# MAGIC | **Business** | Trips, net revenue, revenue per trip; daily trend; top zones; payment types | `gold.daily_trip_summary`, `gold.zone_revenue`, `gold.fact_trips` |
# MAGIC | **Pipeline health** | Runs committed / failed, warn rate; rows and duration per run; run history; rejected rows by rule; current watermarks | `control.pipeline_runs`, `control.table_watermarks`, `silver.taxi_trips_quarantine` |
# MAGIC
# MAGIC **Choices**
# MAGIC - Only months with at least 1,000 trips are shown. A month file also contains a few late
# MAGIC   trips from the month before (e.g. 6 trips in Dec 2024 inside the Jan 2025 file); ranking or
# MAGIC   trending those would be misleading.
# MAGIC - Debug batches (`debug_...`) are excluded from the pipeline page.
# MAGIC - The dashboard is saved in your workspace folder, **not** in this Git folder: a dashboard
# MAGIC   inside the Git folder becomes a file that changes every time it is edited, which would leave
# MAGIC   uncommitted changes and block `git pull`. This notebook is the source of truth.
# MAGIC - Every dataset query is run once here first, so a SQL error shows up in this notebook instead
# MAGIC   of as a broken widget.

# COMMAND ----------

import json, os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import dashboards

from nyc_taxi.config import CATALOG

DASHBOARD_NAME = "NYC Taxi Pipeline"
MIN_TRIPS_PER_MONTH = 1000

w = WorkspaceClient()
me = w.current_user.me().user_name
PARENT = f"/Users/{me}/nyc-taxi-dashboards"

warehouses = list(w.warehouses.list())
if not warehouses:
    raise RuntimeError("No SQL warehouse found: the dashboard needs one to run its queries")
WAREHOUSE_ID = warehouses[0].id
print("Warehouse:", warehouses[0].name, f"({WAREHOUSE_ID})")
print("Folder:   ", PARENT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Datasets (SQL run by the dashboard)

# COMMAND ----------

G, C, S = f"{CATALOG}.gold", f"{CATALOG}.control", f"{CATALOG}.silver"
NOT_DEBUG = "left(batch_id, 6) <> 'debug_'"

DATASETS = {
    # One row: headline numbers for the loaded months
    "ds_business_kpi": f"""
WITH months AS (
  SELECT date_trunc('MONTH', date) AS month FROM {G}.daily_trip_summary
  GROUP BY 1 HAVING SUM(trips) >= {MIN_TRIPS_PER_MONTH})
SELECT SUM(d.trips)                                   AS trips,
       ROUND(SUM(d.net_revenue), 2)                   AS net_revenue,
       ROUND(SUM(d.net_revenue) / SUM(d.trips), 2)    AS revenue_per_trip,
       ROUND(SUM(d.tips) / SUM(d.net_revenue), 4)     AS tip_share
FROM {G}.daily_trip_summary d
JOIN months m ON date_trunc('MONTH', d.date) = m.month""",

    # One row per day
    "ds_daily": f"""
WITH months AS (
  SELECT date_trunc('MONTH', date) AS month FROM {G}.daily_trip_summary
  GROUP BY 1 HAVING SUM(trips) >= {MIN_TRIPS_PER_MONTH})
SELECT d.date, d.day_name, d.is_weekend, d.trips, ROUND(d.net_revenue, 2) AS net_revenue,
       d.avg_revenue_per_trip, d.avg_distance_mi, d.avg_duration_min
FROM {G}.daily_trip_summary d
JOIN months m ON date_trunc('MONTH', d.date) = m.month
ORDER BY d.date""",

    # Top 10 pickup zones by net revenue over the loaded months
    "ds_top_zones": f"""
WITH months AS (
  SELECT month_key FROM {G}.zone_revenue
  GROUP BY month_key HAVING SUM(trips) >= {MIN_TRIPS_PER_MONTH}),
z AS (
  SELECT zone, borough, SUM(trips) AS trips, SUM(net_revenue) AS net_revenue
  FROM {G}.zone_revenue JOIN months USING (month_key)
  GROUP BY zone, borough)
SELECT zone, borough, trips,
       ROUND(net_revenue, 2)                               AS net_revenue,
       ROUND(net_revenue / trips, 2)                       AS revenue_per_trip,
       ROUND(net_revenue / SUM(net_revenue) OVER (), 4)    AS revenue_share
FROM z
ORDER BY net_revenue DESC
LIMIT 10""",

    # Trips and net revenue by payment type (reversal rows count in revenue, not in trips)
    "ds_payment": f"""
SELECT payment_type_name,
       COUNT_IF(NOT is_reversal)    AS trips,
       ROUND(SUM(total_amount), 2)  AS net_revenue
FROM {G}.fact_trips
GROUP BY payment_type_name
ORDER BY net_revenue DESC""",

    # One row: pipeline headline numbers
    "ds_pipeline_kpi": f"""
SELECT COUNT(DISTINCT CASE WHEN layer = 'commit' AND status = 'SUCCESS' THEN batch_id END) AS committed_runs,
       COUNT(DISTINCT CASE WHEN status = 'FAILED' THEN batch_id END)                     AS failed_runs,
       ROUND(SUM(CASE WHEN layer = 'silver' AND table_name = 'taxi_trips' THEN rows_warned END)
           / SUM(CASE WHEN layer = 'silver' AND table_name = 'taxi_trips' THEN rows_read END), 4)
                                                                                          AS warn_rate
FROM {C}.pipeline_runs
WHERE {NOT_DEBUG}""",

    # One row per batch (job run)
    "ds_runs": f"""
SELECT batch_id,
       MIN(start_time) AS started_at,
       date_format(MIN(start_time), 'MM-dd HH:mm') AS run_label,
       -- Sum of step durations, not last end - first start: re-running part of a batch
       -- later (e.g. an idempotency test) would otherwise stretch the run to hours.
       ROUND(SUM(unix_timestamp(end_time) - unix_timestamp(start_time)) / 60, 1) AS duration_min,
       MAX(CASE WHEN layer = 'bronze' AND table_name = 'taxi_trips' THEN rows_written  END) AS trips_extracted,
       MAX(CASE WHEN layer = 'silver' AND table_name = 'taxi_trips' THEN rows_written  END) AS trips_merged,
       MAX(CASE WHEN layer = 'silver' AND table_name = 'taxi_trips' THEN rows_rejected END) AS rejected,
       MAX(CASE WHEN layer = 'silver' AND table_name = 'taxi_trips' THEN rows_warned   END) AS warned,
       CASE WHEN MAX(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) = 1 THEN 'FAILED'
            WHEN MAX(CASE WHEN layer = 'commit' AND status = 'SUCCESS' THEN 1 ELSE 0 END) = 1 THEN 'COMMITTED'
            ELSE 'NOT COMMITTED' END                                                     AS outcome,
       CAST(MAX(CASE WHEN layer = 'bronze' AND table_name = 'taxi_trips' THEN watermark_from END) AS STRING) AS w_old,
       CAST(MAX(CASE WHEN layer = 'bronze' AND table_name = 'taxi_trips' THEN watermark_to   END) AS STRING) AS w_new
FROM {C}.pipeline_runs
WHERE {NOT_DEBUG}
GROUP BY batch_id
ORDER BY started_at DESC""",

    # Rejected rows by the rule they broke (a row can break several rules)
    "ds_reject_rules": f"""
SELECT rule, COUNT(*) AS rows
FROM {S}.taxi_trips_quarantine
LATERAL VIEW explode(_dq_failed_rules) r AS rule
WHERE left(_batch_id, 6) <> 'debug_'
GROUP BY rule
ORDER BY rows DESC""",

    "ds_watermarks": f"""
SELECT table_name, CAST(last_watermark AS STRING) AS last_watermark, last_batch_id,
       CAST(updated_at AS STRING) AS updated_at
FROM {C}.table_watermarks
ORDER BY table_name""",
}

# Run every query once: fail here, not in the dashboard
for name, sql in DATASETS.items():
    n = spark.sql(sql).count()
    print(f"{name:18s} {n:>5,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets and layout
# MAGIC The canvas is 6 columns wide; `pos(x, y, width, height)`.

# COMMAND ----------

USD = {"type": "number-currency", "currencyCode": "USD",
       "abbreviation": "compact", "decimalPlaces": {"type": "max", "places": 2}}
PCT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}
COMPACT = {"type": "number-plain", "abbreviation": "compact",
           "decimalPlaces": {"type": "max", "places": 1}}


def pos(x, y, width, height):
    return {"x": x, "y": y, "width": width, "height": height}


def query(dataset, fields):
    """Raw columns of a dataset (disaggregated: every dataset row is one mark / row)."""
    return [{"name": "main_query",
             "query": {"datasetName": dataset,
                       "fields": [{"name": f, "expression": f"`{f}`"} for f in fields],
                       "disaggregated": True}}]


def frame(title):
    return {"showTitle": True, "title": title}


def text(name, markdown, p):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": [markdown]}},
            "position": p}


def counter(name, dataset, field, title, p, fmt=None):
    value = {"fieldName": field, "displayName": title}
    if fmt:
        value["format"] = fmt
    return {"widget": {"name": name, "queries": query(dataset, [field]),
                       "spec": {"version": 2, "widgetType": "counter",
                                "encodings": {"value": value}, "frame": frame(title)}},
            "position": p}


def chart(kind, name, dataset, x, y, title, p, x_type="temporal",
          x_title=None, y_title=None, sort_by_y=False):
    x_scale = {"type": x_type}
    if sort_by_y:
        x_scale["sort"] = {"by": "y-reversed"}        # largest bar first
    return {"widget": {"name": name, "queries": query(dataset, [x, y]),
                       "spec": {"version": 3, "widgetType": kind,
                                "encodings": {
                                    "x": {"fieldName": x, "scale": x_scale,
                                          "displayName": x_title or x},
                                    "y": {"fieldName": y, "scale": {"type": "quantitative"},
                                          "displayName": y_title or y}},
                                "frame": frame(title)}},
            "position": p}


def table(name, dataset, columns, title, p):
    """columns: list of (field, header)."""
    return {"widget": {"name": name, "queries": query(dataset, [f for f, _ in columns]),
                       "spec": {"version": 2, "widgetType": "table",
                                "encodings": {"columns": [{"fieldName": f, "displayName": h}
                                                          for f, h in columns]},
                                "frame": frame(title)}},
            "position": p}


business = [
    text("t_business",
         "## NYC Yellow Taxi: trips and revenue\n"
         "Gold layer of the incremental pipeline. Source data is a 10% sample per month, "
         "with a few simulated test changes, so totals show the pipeline working, not the "
         "real size of the market.", pos(0, 0, 6, 2)),
    counter("c_trips", "ds_business_kpi", "trips", "Trips", pos(0, 2, 2, 3), COMPACT),
    counter("c_revenue", "ds_business_kpi", "net_revenue", "Net revenue", pos(2, 2, 2, 3), USD),
    counter("c_rev_trip", "ds_business_kpi", "revenue_per_trip", "Revenue per trip",
            pos(4, 2, 2, 3), USD),
    chart("line", "l_trips", "ds_daily", "date", "trips", "Trips per day",
          pos(0, 5, 3, 6), x_title="Date", y_title="Trips"),
    chart("line", "l_revenue", "ds_daily", "date", "net_revenue", "Net revenue per day (USD)",
          pos(3, 5, 3, 6), x_title="Date", y_title="Net revenue"),
    chart("bar", "b_zones", "ds_top_zones", "zone", "net_revenue",
          "Top 10 pickup zones by net revenue (USD)", pos(0, 11, 4, 7),
          x_type="categorical", x_title="Zone", y_title="Net revenue", sort_by_y=True),
    chart("bar", "b_payment", "ds_payment", "payment_type_name", "net_revenue",
          "Net revenue by payment type (USD)", pos(4, 11, 2, 7),
          x_type="categorical", x_title="Payment type", y_title="Net revenue", sort_by_y=True),
    table("tb_zones", "ds_top_zones",
          [("zone", "Zone"), ("borough", "Borough"), ("trips", "Trips"),
           ("net_revenue", "Net revenue"), ("revenue_per_trip", "Revenue per trip"),
           ("revenue_share", "Share of revenue")],
          "Top zones: many trips or expensive trips?", pos(0, 18, 6, 7)),
]

pipeline = [
    text("t_pipeline",
         "## Pipeline health\n"
         "One row per job run (batch). A run is COMMITTED only when every check passed and the "
         "watermark moved; a FAILED run leaves the watermark where it was. Each row shows the "
         "latest attempt of a batch: re-running a batch replaces its audit rows.", pos(0, 0, 6, 2)),
    counter("c_committed", "ds_pipeline_kpi", "committed_runs", "Committed runs", pos(0, 2, 2, 3)),
    counter("c_failed", "ds_pipeline_kpi", "failed_runs", "Failed runs", pos(2, 2, 2, 3)),
    counter("c_warn", "ds_pipeline_kpi", "warn_rate", "Trips with a DQ warning",
            pos(4, 2, 2, 3), PCT),
    chart("bar", "b_extracted", "ds_runs", "run_label", "trips_extracted",
          "Trips extracted per run", pos(0, 5, 3, 6), x_type="categorical",
          x_title="Run start (UTC)", y_title="Trips"),
    chart("bar", "b_duration", "ds_runs", "run_label", "duration_min",
          "Processing time per run (minutes)", pos(3, 5, 3, 6), x_type="categorical",
          x_title="Run start (UTC)", y_title="Minutes"),
    table("tb_runs", "ds_runs",
          [("started_at", "Started (UTC)"), ("batch_id", "Batch"), ("outcome", "Outcome"),
           ("duration_min", "Processing min"), ("trips_extracted", "Extracted"),
           ("trips_merged", "Merged"), ("rejected", "Rejected"), ("warned", "Warned"),
           ("w_old", "Window from"), ("w_new", "Window to")],
          "Run history", pos(0, 11, 6, 5)),
    chart("bar", "b_rules", "ds_reject_rules", "rule", "rows", "Rejected rows by rule",
          pos(0, 16, 3, 6), x_type="categorical", x_title="Rule", y_title="Rows",
          sort_by_y=True),
    table("tb_watermarks", "ds_watermarks",
          [("table_name", "Table"), ("last_watermark", "Watermark"),
           ("last_batch_id", "Last batch"), ("updated_at", "Updated (UTC)")],
          "Current watermarks", pos(3, 16, 3, 6)),
]

SPEC = {
    "datasets": [{"name": n, "displayName": n.removeprefix("ds_"), "queryLines": [sql.strip()]}
                 for n, sql in DATASETS.items()],
    "pages": [
        {"name": "business", "displayName": "Business", "pageType": "PAGE_TYPE_CANVAS",
         "layout": business},
        {"name": "pipeline", "displayName": "Pipeline health", "pageType": "PAGE_TYPE_CANVAS",
         "layout": pipeline},
    ],
}

# Every widget must use a dataset that exists
used = {q["query"]["datasetName"] for page in SPEC["pages"] for item in page["layout"]
        for q in item["widget"].get("queries", [])}
assert used <= set(DATASETS), f"Unknown datasets: {used - set(DATASETS)}"
print(f"{len(DATASETS)} datasets, {sum(len(p['layout']) for p in SPEC['pages'])} widgets")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create or update, then publish

# COMMAND ----------

def as_dashboard(**kw):
    return dashboards.Dashboard(**kw)


def create(**kw):
    try:                                   # newer SDK: dashboard=Dashboard(...)
        return w.lakeview.create(dashboard=as_dashboard(**kw))
    except TypeError:                      # older SDK: keyword arguments
        return w.lakeview.create(**kw)


def update(dashboard_id, **kw):
    try:
        return w.lakeview.update(dashboard_id, dashboard=as_dashboard(**kw))
    except TypeError:
        return w.lakeview.update(dashboard_id, **kw)


w.workspace.mkdirs(PARENT)
serialized = json.dumps(SPEC)

# Find the dashboard in its workspace folder. lakeview.list() does not return the path,
# so it cannot tell which folder a dashboard is in; the workspace listing can, and its
# resource_id is the dashboard id.
def dashboard_name(obj) -> str:
    return obj.path.rsplit("/", 1)[-1].removesuffix(".lvdash.json")

existing = [o for o in w.workspace.list(PARENT)
            if o.object_type is not None and o.object_type.value == "DASHBOARD"
            and dashboard_name(o) == DASHBOARD_NAME]
if len(existing) > 1:
    raise RuntimeError(f"{len(existing)} dashboards named '{DASHBOARD_NAME}' in {PARENT}")
if existing and not existing[0].resource_id:
    raise RuntimeError(f"Found {existing[0].path} but no dashboard id: update it by hand once")

if existing:
    dash = update(existing[0].resource_id, display_name=DASHBOARD_NAME,
                  warehouse_id=WAREHOUSE_ID, serialized_dashboard=serialized)
    action = "updated"
else:
    dash = create(display_name=DASHBOARD_NAME, warehouse_id=WAREHOUSE_ID,
                  serialized_dashboard=serialized, parent_path=PARENT)
    action = "created"

w.lakeview.publish(dash.dashboard_id, warehouse_id=WAREHOUSE_ID, embed_credentials=True)

host = w.config.host.rstrip("/")
print(f"Dashboard {action} and published: {DASHBOARD_NAME}")
print(f"Draft:     {host}/dashboardsv3/{dash.dashboard_id}")
print(f"Published: {host}/dashboardsv3/{dash.dashboard_id}/published")
