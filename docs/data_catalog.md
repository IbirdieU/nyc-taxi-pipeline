# Data Catalog

Tables in the Unity Catalog catalog `nyc_taxi`, with the business rules needed to query them correctly.
Types and row counts come from the tables themselves (2026-12-31, after Test Run 2 and the failure tests).

| Schema | Table | Grain | Rows | Load |
| --- | --- | --- | ---: | --- |
| `gold` | [`dim_zone`](#golddim_zone) | One row per TLC taxi zone | 265 | Overwrite every run |
| `gold` | [`dim_date`](#golddim_date) | One row per calendar day, 2009–2030 | 8,035 | Overwrite every run |
| `gold` | [`fact_trips`](#goldfact_trips) | One row per trip | 705,292 | `MERGE` on `trip_id` |
| `gold` | [`daily_trip_summary`](#golddaily_trip_summary) | One row per pickup date | 60 | Overwrite every run |
| `gold` | [`zone_revenue`](#goldzone_revenue) | One row per month and pickup zone | 505 | Overwrite every run |
| `silver` | [`taxi_trips`](#silvertaxi_trips) | One row per trip (latest version) | 705,292 | `MERGE` on `trip_id` |
| `silver` | [`taxi_trips_quarantine`](#silvertaxi_trips_quarantine) | One row per rejected trip version | 24 | Delete batch, then append |
| `control` | [`table_config`](#controltable_config) | One row per source table | 2 | Setup script |
| `control` | [`table_watermarks`](#controltable_watermarks) | One row per incremental table | 1 | Updated only on commit |
| `control` | [`pipeline_runs`](#controlpipeline_runs) | One row per batch, table and layer | 49 | Delete batch row, then append |

Diagrams: [schema diagrams](#schema-diagrams).

**Conventions**
- **Keys are enforced by checks, not constraints.** Silver and Gold tables are written from DataFrames, so Delta marks every column nullable. Uniqueness of `trip_id` and the joins from `fact_trips` to both dimensions are checked by `04_validate_and_commit` before every watermark commit.
- **Time zones.** `pickup_datetime` and `dropoff_datetime` are New York local time as recorded by TLC, so `date_key` is the New York business date. Every pipeline timestamp (`source_*_at`, `_ingested_at`, watermarks, run times) is UTC.
- **Lineage columns** start with `_`.
- **Sample data.** The source holds a 10% random sample per month, plus a few test changes logged in `dbo.simulation_log`. Totals show the pipeline working, not the size of the market; averages and shares still read correctly.

---

## Schema diagrams

Lines join the exact columns: crow's foot = many, double bar = exactly one, circle = optional (zero).
Both diagrams are drawn with Graphviz from [`diagrams/make_diagrams.py`](diagrams/make_diagrams.py); re-run it after changing a table.

![Gold layer, all columns](diagrams/gold_schema_full.png)

Control tables: `table_config` drives the run, `table_watermarks` holds the committed progress of each incremental table, and `pipeline_runs` logs every step.

![Control tables](diagrams/control_schema.png)

`pipeline_runs.table_name` holds the Gold table name on `gold` rows, so the link to
`table_config` applies to `bronze`, `silver` and `commit` rows.

---

## Gold layer

A star schema: `fact_trips` with two dimensions, plus two summary tables rebuilt from the fact.

### Counting rules (all Gold summaries)

TLC records a refund or correction as a separate row with negative amounts (`total_amount < 0`). These rows are kept so revenue nets out, and flagged with `is_reversal`.

| Measure | Rule |
| --- | --- |
| `trips` | Rows where `is_reversal = false`. A refund row is not a new trip. |
| `reversals` | Rows where `is_reversal = true`. |
| `net_revenue` | `SUM(total_amount)` over **all** rows, so refunds offset their charges. |
| `reversal_amount` | `SUM(total_amount)` over reversal rows; `0` when there are none. |
| `tips` | `SUM(tip_amount)` over all rows. |
| `avg_revenue_per_trip` | `net_revenue / trips`; NULL when `trips = 0`. |
| Averages of distance and duration | Over trips only (reversal rows excluded). |

### gold.dim_zone

- **Purpose:** Names and boroughs of the 265 TLC taxi zones, for pickup and dropoff locations.
- **Source:** `silver.taxi_zones` (full load of `dbo.taxi_zones` every run).
- **Grain:** One row per `location_id`.

| Column | Type | Key | Description |
| --- | --- | --- | --- |
| location_id | int | PK | TLC zone id, 1–265. Joined from `fact_trips.pu_location_id` and `do_location_id`. |
| borough | string | | Borough, e.g. Manhattan, Queens. |
| zone | string | | Zone name, e.g. JFK Airport, Midtown Center. |
| service_zone | string | | TLC service area, e.g. Yellow Zone, Airports, Boro Zone. |
| is_unknown | boolean | | `true` for ids 264 and 265, which TLC uses for unknown or outside-NYC locations. |

### gold.dim_date

- **Purpose:** Calendar attributes for grouping and filtering by date.
- **Source:** Generated in Spark, not read from Silver.
- **Grain:** One row per day from 2009-01-01 (first TLC data) to 2030-12-31.

| Column | Type | Key | Description |
| --- | --- | --- | --- |
| date_key | int | PK | Date as `yyyymmdd`, e.g. `20250115`. Joined from `fact_trips.pickup_date_key`. |
| date | date | | Calendar date. |
| year | int | | Year. |
| quarter | int | | Quarter, 1–4. |
| month | int | | Month, 1–12. |
| month_name | string | | Month name, e.g. January. |
| day_of_month | int | | Day of month, 1–31. |
| day_of_week | int | | ISO day of week: Monday = 1 … Sunday = 7. |
| day_name | string | | Day name, e.g. Monday. |
| week_of_year | int | | ISO week number. |
| is_weekend | boolean | | `true` on Saturday and Sunday. |

### gold.fact_trips

- **Purpose:** One trip per row with keys to both dimensions and every amount, for any trip-level analysis.
- **Source:** `silver.taxi_trips`, rows changed in the current watermark window (`source_updated_at > W_old`).
- **Grain:** One row per `trip_id`.
- **Load:** `MERGE` on `trip_id`; an existing row is updated only when the incoming `source_updated_at` is newer, so re-runs change nothing. Rows are selected by the watermark window rather than by batch id, so a retry after a failed run still picks up rows that the failed run already wrote to Silver.

| Column | Type | Key | Description |
| --- | --- | --- | --- |
| trip_id | bigint | PK | Trip id from the source (`dbo.taxi_trips` identity). |
| pickup_date_key | int | FK → `dim_date` | Pickup date as `yyyymmdd` (New York date). |
| pu_location_id | int | FK → `dim_zone` | Pickup zone. |
| do_location_id | int | FK → `dim_zone` | Dropoff zone. |
| vendor_id | int | | TPEP provider code (1, 2, 6, 7 are known values). |
| ratecode_id | int | | Rate code: 1 standard, 2 JFK, 3 Newark, 4 Nassau/Westchester, 5 negotiated, 6 group ride, 99 unknown. |
| payment_type | int | | TLC payment code, see `payment_type_name`. |
| payment_type_name | string | | 0 Flex Fare, 1 Credit card, 2 Cash, 3 No charge, 4 Dispute, 5 Unknown, 6 Voided trip; any other code is `Other`. |
| pickup_datetime | timestamp | | Meter engaged (New York local time). |
| dropoff_datetime | timestamp | | Meter disengaged (New York local time). |
| duration_min | double | | Dropoff minus pickup, in minutes, rounded to 2 decimals. |
| passenger_count | int | | Passengers reported by the driver; NULL on most Flex Fare trips. |
| trip_distance | decimal(10,2) | | Distance in miles from the taximeter. |
| fare_amount | decimal(10,2) | | Time-and-distance fare. |
| extra | decimal(10,2) | | Rush-hour and overnight charges. |
| mta_tax | decimal(10,2) | | MTA tax. |
| tip_amount | decimal(10,2) | | Tip; card tips only (cash tips are not recorded). |
| tolls_amount | decimal(10,2) | | Tolls paid. |
| improvement_surcharge | decimal(10,2) | | Improvement surcharge. |
| congestion_surcharge | decimal(10,2) | | New York State congestion surcharge. |
| airport_fee | decimal(10,2) | | Fee for pickups at LaGuardia and JFK. |
| cbd_congestion_fee | decimal(10,2) | | MTA Congestion Relief Zone toll (from January 2025). |
| total_amount | decimal(10,2) | | Total charged to the passenger, cash tips excluded. Negative on reversal rows. |
| is_reversal | boolean | | `true` when `total_amount < 0` (refund or correction). See counting rules. |
| source_updated_at | timestamp | | Version of the row: `updated_at` in the source (UTC). Used by the `MERGE` guard. |
| _batch_id | string | | Batch that last inserted or updated the row in Silver. |
| _gold_loaded_at | timestamp | | When the row was last written to `fact_trips` (UTC). |

### gold.daily_trip_summary

- **Purpose:** Daily trend of volume and revenue.
- **Source:** `gold.fact_trips` grouped by pickup date, joined to `dim_date`.
- **Grain:** One row per pickup date that has at least one row in the fact.
- **Load:** Rebuilt in full every run, so a trip whose date changes moves out of its old day.

| Column | Type | Key | Description |
| --- | --- | --- | --- |
| date_key | int | PK, FK → `dim_date` | Pickup date as `yyyymmdd`. |
| date | date | | Pickup date. |
| day_name | string | | Day name. |
| is_weekend | boolean | | Saturday or Sunday. |
| trips | bigint | | Trips, reversal rows excluded. |
| reversals | bigint | | Reversal rows. |
| passengers | bigint | | Sum of `passenger_count` over trips. |
| avg_distance_mi | decimal(11,2) | | Average trip distance in miles. |
| avg_duration_min | double | | Average trip duration in minutes. |
| net_revenue | decimal(20,2) | | Sum of `total_amount`, reversal rows included. |
| reversal_amount | decimal(20,2) | | Sum of `total_amount` on reversal rows (0 or negative). |
| tips | decimal(20,2) | | Sum of `tip_amount`. |
| avg_revenue_per_trip | decimal(21,2) | | `net_revenue / trips`. |

### gold.zone_revenue

- **Purpose:** Which pickup zones earn the most each month, and whether by volume or by price.
- **Source:** `gold.fact_trips` grouped by month and pickup zone, joined to `dim_zone`.
- **Grain:** One row per `month_key` and `pu_location_id`.
- **Load:** Rebuilt in full every run.

| Column | Type | Key | Description |
| --- | --- | --- | --- |
| month_key | int | PK | Pickup month as `yyyymm`, e.g. `202501`. |
| pu_location_id | int | PK, FK → `dim_zone` | Pickup zone. |
| borough | string | | Borough of the zone. |
| zone | string | | Zone name. |
| service_zone | string | | TLC service area. |
| is_unknown | boolean | | Zone 264 or 265. |
| trips | bigint | | Trips, reversal rows excluded. |
| reversals | bigint | | Reversal rows. |
| net_revenue | decimal(20,2) | | Sum of `total_amount`, reversal rows included. |
| reversal_amount | decimal(20,2) | | Sum of `total_amount` on reversal rows. |
| tips | decimal(20,2) | | Sum of `tip_amount`. |
| avg_revenue_per_trip | decimal(21,2) | | `net_revenue / trips`. |
| revenue_share | decimal(27,6) | | Zone's `net_revenue` divided by the month's total across all zones; sums to 1 within a month. |
| revenue_rank | int | | Dense rank of `net_revenue` within the month, 1 = highest. |

**Note:** a month file contains a few late trips from the previous month (6 trips in December 2024 in this data). Filter or ignore months with very few trips before ranking or trending.

---

## Silver layer

### silver.taxi_trips

- **Purpose:** Clean, typed, deduplicated trips: the current state of every source trip that passed the reject rules.
- **Source:** `bronze.taxi_trips` rows of the current batch.
- **Grain:** One row per `trip_id` (latest version).
- **Load:** Columns renamed to snake_case and cast, reject rules applied, latest version kept per `trip_id`, then `MERGE` on `trip_id`. An existing row is updated only when the incoming `source_updated_at` is newer, so re-runs and retries change nothing.

| Column | Type | Key | Description |
| --- | --- | --- | --- |
| trip_id | bigint | PK | Trip id from the source. |
| vendor_id | int | | Source `VendorID`. |
| pickup_datetime | timestamp | | Source `tpep_pickup_datetime` (New York local time). |
| dropoff_datetime | timestamp | | Source `tpep_dropoff_datetime` (New York local time). |
| passenger_count | int | | Passengers. |
| trip_distance | decimal(10,2) | | Miles. |
| ratecode_id | int | | Source `RatecodeID`. |
| store_and_fwd_flag | string | | `Y` when the trip was stored in the vehicle and sent later. |
| pu_location_id | int | | Source `PULocationID`. |
| do_location_id | int | | Source `DOLocationID`. |
| payment_type | int | | TLC payment code. |
| fare_amount … cbd_congestion_fee | decimal(10,2) | | Amounts as in `fact_trips` (`Airport_fee` renamed to `airport_fee`). |
| total_amount | decimal(10,2) | | Total charged. |
| source_created_at | timestamp | | `created_at` in the source (UTC). |
| source_updated_at | timestamp | | `updated_at` in the source (UTC): the row's version. |
| _batch_id | string | | Batch that last inserted or updated the row. |
| _ingested_at | timestamp | | When that batch wrote the row to Bronze (UTC). |

**Data quality:** 4 reject rules send rows to quarantine (`pickup_null`, `dropoff_before_pickup`, `pickup_out_of_range`, `invalid_location_id`). 11 warn rules keep the row and only count it in `pipeline_runs.rows_warned`; the rule names are not stored per row. Rules live in `src/nyc_taxi/quality.py`.
- `pickup_out_of_range`: pickup before 2009-01-01 or more than 1 day after `source_created_at`. A trip cannot start after its row was written; the extra day allows for clock skew.
- Flex Fare trips (`payment_type = 0`) leave `passenger_count`, `ratecode_id`, `store_and_fwd_flag`, `congestion_surcharge` and `airport_fee` NULL by design, so NULLs in those columns are only flagged for other payment types.

### silver.taxi_trips_quarantine

- **Purpose:** Rows that broke at least one reject rule, kept for review instead of being dropped.
- **Grain:** One row per rejected trip version per batch.
- **Load:** Rows of the same `_batch_id` are deleted first, then the batch's rejected rows are appended, so a re-run does not duplicate them.

Same columns as `silver.taxi_trips`, plus:

| Column | Type | Description |
| --- | --- | --- |
| _dq_failed_rules | array&lt;string&gt; | Names of every reject rule the row broke. |
| _quarantined_at | timestamp | When the row was written to quarantine (UTC). |

---

## Control layer

Metadata and audit tables that drive the pipeline and record every run. Defined in `setup/02_create_control_tables.sql`.

### control.table_config

- **Purpose:** Which source tables to load and how. Adding a source table means adding a row here.
- **Grain:** One row per source table (`taxi_trips`: MERGE on `updated_at`; `taxi_zones`: FULL).

| Column | Type | Null | Description |
| --- | --- | --- | --- |
| table_name | string | No | Logical name, used as the key everywhere (e.g. `taxi_trips`). |
| source_schema | string | No | Schema in Azure SQL (`dbo`). |
| source_table | string | No | Table in Azure SQL. |
| load_type | string | No | `FULL` = reload everything; `MERGE` = incremental by watermark and upsert by primary key. |
| primary_key | string | Yes | Upsert and dedup key; NULL for FULL loads. |
| watermark_column | string | Yes | Column used for the incremental extract; NULL for FULL loads. |
| bronze_table | string | No | Target Bronze table (`schema.table`). |
| silver_table | string | No | Target Silver table (`schema.table`). |
| active | boolean | No | Inactive tables are skipped by the Job. |
| updated_at | timestamp | No | Last change to this config row. |

### control.table_watermarks

- **Purpose:** How far each incremental table has been loaded and validated.
- **Grain:** One row per incremental table.
- **Load:** Starts at `1900-01-01` (a sentinel older than any data, so the first run loads everything). Written only by `04_validate_and_commit`, after every check of the batch passed.

| Column | Type | Null | Description |
| --- | --- | --- | --- |
| table_name | string | No | Matches `table_config.table_name`. |
| last_watermark | timestamp | No | Highest source `updated_at` fully loaded and validated (UTC). The next run reads rows after it. |
| last_batch_id | string | Yes | Batch that committed this watermark; NULL before the first run. |
| updated_at | timestamp | No | When the watermark was last committed. |

### control.pipeline_runs

- **Purpose:** Audit log of every step: what was read and written, the window, and the outcome. Source of the dashboard's Pipeline health page.
- **Grain:** One row per `batch_id`, `table_name` and `layer`.
- **Load:** Each step writes a `RUNNING` row when it starts and sets `SUCCESS` or `FAILED` when it ends. Re-running a batch replaces its rows, so the table keeps the **latest attempt** of each batch.

| Column | Type | Null | Description |
| --- | --- | --- | --- |
| batch_id | string | No | Shared by all tasks of one Job run, e.g. `20261229_020513_fe3731`. Manual runs start with `debug_`. |
| table_name | string | No | Source table for `bronze` and `silver` rows; Gold table name for `gold` rows. |
| layer | string | No | `bronze`, `silver`, `gold`, or `commit` (the watermark commit after validation). |
| status | string | No | `RUNNING`, `SUCCESS` or `FAILED`. |
| rows_read | bigint | Yes | Rows read by the step. |
| rows_written | bigint | Yes | Rows written: appended to Bronze, inserted + updated by a `MERGE`, or rows in a rebuilt table. |
| rows_rejected | bigint | Yes | Rows sent to quarantine (silver). |
| rows_warned | bigint | Yes | Rows that passed with at least one warn rule (silver). |
| watermark_from | timestamp | Yes | `W_old` used by this batch (exclusive). |
| watermark_to | timestamp | Yes | `W_new` used by this batch (inclusive). |
| error_message | string | Yes | Error text when `status = FAILED`. |
| start_time | timestamp | No | Step start (UTC). |
| end_time | timestamp | Yes | Step end (UTC); NULL while running or if the step died. |
