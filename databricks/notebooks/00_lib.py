# Databricks notebook source
# MAGIC %md
# MAGIC # Earthquake pipeline: shared code
# MAGIC Settings, table definitions and transformations. The other notebooks load this file with `%run ./00_lib`. It does nothing on its own.

# COMMAND ----------

import json
import time
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import requests
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
# Delta is the format on Databricks. Only the local test harness changes this, and only
# when Delta cannot be downloaded (MERGE then cannot be tested locally).
TABLE_FORMAT = "DELTA"
API_ROW_LIMIT = 20000
RETRYABLE_STATUS = {429, 500, 502, 503, 504}

T_BRONZE = "bronze_usgs_responses"
T_STAGING = "staging_events"
T_SILVER = "silver_earthquakes"
T_REJECTS = "silver_rejected_events"
T_DQ = "dq_results"

SILVER_COLUMNS = [
    "event_id", "time_utc", "updated_utc", "event_date",
    "latitude", "longitude", "depth_km", "magnitude", "mag_type",
    "magnitude_band", "depth_class", "region", "place",
    "event_type", "status", "tsunami", "sig", "felt", "alert", "source_net",
    "quality_flag",
]

BRONZE_DDL = "fetch_date DATE, fetched_at TIMESTAMP, run_id STRING, http_status INT, feature_count INT, payload STRING"
REJECT_DDL = "run_id STRING, rejected_at TIMESTAMP, reject_reason STRING, event_id STRING, raw_json STRING"
DQ_DDL = "run_id STRING, checked_at TIMESTAMP, check_name STRING, passed BOOLEAN, blocking BOOLEAN, detail STRING"
SILVER_DDL = (
    "event_id STRING, time_utc TIMESTAMP, updated_utc TIMESTAMP, event_date DATE, "
    "latitude DOUBLE, longitude DOUBLE, depth_km DOUBLE, magnitude DOUBLE, mag_type STRING, "
    "magnitude_band STRING, depth_class STRING, region STRING, place STRING, event_type STRING, "
    "status STRING, tsunami INT, sig INT, felt INT, alert STRING, source_net STRING, "
    "quality_flag STRING, loaded_at TIMESTAMP"
)

# Shape of one USGS GeoJSON response. Anything not listed here is ignored.
USGS_PAYLOAD_SCHEMA = (
    "`type` STRING, features ARRAY<STRUCT<id: STRING, "
    "geometry: STRUCT<coordinates: ARRAY<DOUBLE>>, "
    "properties: STRUCT<mag: DOUBLE, magType: STRING, `time`: BIGINT, updated: BIGINT, place: STRING, "
    "`type`: STRING, status: STRING, tsunami: INT, sig: INT, felt: INT, alert: STRING, net: STRING>>>"
)


@dataclass(frozen=True)
class Config:
    catalog: str = "workspace"
    schema: str = "earthquake"
    source: str = "usgs_api"                     # "usgs_api" or "volume" (fallback: files uploaded by hand)
    landing_path: str = "/Volumes/workspace/earthquake/landing"
    lookback_days: int = 3
    min_magnitude: float = 2.5
    max_reject_pct: float = 5.0
    max_missing_coords_pct: float = 1.0

    def __post_init__(self):
        if not 1 <= self.lookback_days <= 60:
            raise ValueError("lookback_days must be between 1 and 60")

    def table(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"


def config_from_widgets() -> Config:
    """Read the job parameters. Every notebook calls this, so one set of settings drives the whole job."""
    dbutils.widgets.text("catalog", "workspace")  # noqa: F821 (dbutils is provided by Databricks)
    dbutils.widgets.text("schema", "earthquake")
    dbutils.widgets.dropdown("source", "usgs_api", ["usgs_api", "volume"])
    dbutils.widgets.text("lookback_days", "3")
    dbutils.widgets.text("min_magnitude", "2.5")
    return Config(
        catalog=dbutils.widgets.get("catalog"),
        schema=dbutils.widgets.get("schema"),
        source=dbutils.widgets.get("source"),
        lookback_days=int(dbutils.widgets.get("lookback_days")),
        min_magnitude=float(dbutils.widgets.get("min_magnitude")),
    )


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def utc_today() -> date:
    return datetime.now(timezone.utc).date()


def utc_run_id() -> str:
    return f"{utc_now():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"


def window_days(cfg: Config, end_day: date) -> list:
    return [end_day - timedelta(days=offset) for offset in range(cfg.lookback_days - 1, -1, -1)]


def publish_run_context(run_id: str, end_day: date) -> None:
    """The bronze task shares its run id and end day with the tasks after it."""
    dbutils.jobs.taskValues.set(key="run_id", value=run_id)  # noqa: F821
    dbutils.jobs.taskValues.set(key="end_day", value=end_day.isoformat())  # noqa: F821


def read_run_context() -> tuple:
    """Downstream tasks read what the bronze task published. Running a notebook by hand falls back to today."""
    today = utc_today().isoformat()
    run_id = dbutils.jobs.taskValues.get(  # noqa: F821
        taskKey="bronze_fetch", key="run_id", default=f"manual-{today}", debugValue=f"manual-{today}")
    end_day = dbutils.jobs.taskValues.get(  # noqa: F821
        taskKey="bronze_fetch", key="end_day", default=today, debugValue=today)
    return run_id, date.fromisoformat(end_day)


# ---------------------------------------------------------------- tables

def ensure_tables(spark, cfg: Config) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{cfg.schema}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg.table(T_BRONZE)} ({BRONZE_DDL}) USING {TABLE_FORMAT}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg.table(T_SILVER)} ({SILVER_DDL}) USING {TABLE_FORMAT}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg.table(T_REJECTS)} ({REJECT_DDL}) USING {TABLE_FORMAT}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg.table(T_DQ)} ({DQ_DDL}) USING {TABLE_FORMAT}")


# ---------------------------------------------------------------- bronze: fetch and archive

class FetchError(RuntimeError):
    pass


def usgs_params(day: date, cfg: Config) -> dict:
    return {
        "format": "geojson",
        "starttime": day.isoformat(),
        "endtime": (day + timedelta(days=1)).isoformat(),
        "minmagnitude": cfg.min_magnitude,
        "orderby": "time-asc",
        "limit": API_ROW_LIMIT,
    }


def check_payload_text(text: str, day: date) -> int:
    """Make sure the text is a complete GeoJSON FeatureCollection for one day. Returns the feature count."""
    try:
        payload = json.loads(text)
    except ValueError as exc:
        raise FetchError(f"{day}: response is not valid JSON ({exc})")
    if not isinstance(payload, dict) or payload.get("type") != "FeatureCollection" \
            or not isinstance(payload.get("features"), list):
        raise FetchError(f"{day}: response is not a GeoJSON FeatureCollection")
    count = len(payload["features"])
    if count >= API_ROW_LIMIT:
        raise FetchError(f"{day}: hit the {API_ROW_LIMIT}-row limit, so the day is incomplete")
    return count


def fetch_usgs_day(day: date, cfg: Config, *, session=None, max_retries: int = 4, sleep=time.sleep):
    """Return (response_text, feature_count) for one day. Retries temporary errors with backoff."""
    session = session or requests.Session()
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(USGS_URL, params=usgs_params(day, cfg), timeout=30)
        except requests.RequestException as exc:
            problem = f"network error: {exc}"
        else:
            if resp.status_code == 200:
                return resp.text, check_payload_text(resp.text, day)
            if resp.status_code not in RETRYABLE_STATUS:
                raise FetchError(f"{day}: HTTP {resp.status_code}, not retrying")
            problem = f"HTTP {resp.status_code}"
        if attempt == max_retries:
            raise FetchError(f"{day}: {problem}, gave up after {attempt} attempts")
        sleep(min(2 ** attempt, 60))
    raise FetchError(f"{day}: unreachable")


def read_volume_file(cfg: Config, day: date) -> str:
    """Fallback source: a GeoJSON file for the day, uploaded to the Volume by hand."""
    path = f"{cfg.landing_path}/usgs_{day.isoformat()}.geojson"
    try:
        with open(path, encoding="utf-8") as fh:
            return fh.read()
    except FileNotFoundError:
        raise FetchError(f"{day}: no file at {path}")


def fetch_window(cfg: Config, end_day: date, run_id: str, *, session=None, sleep=time.sleep) -> list:
    rows = []
    for day in window_days(cfg, end_day):
        if cfg.source == "volume":
            text = read_volume_file(cfg, day)
            count = check_payload_text(text, day)
        else:
            text, count = fetch_usgs_day(day, cfg, session=session, sleep=sleep)
        rows.append((day, utc_now(), run_id, 200, count, text))
    return rows


def write_bronze(spark, cfg: Config, rows: list) -> int:
    """Bronze is append-only: every response is kept, so any later step can be replayed."""
    spark.createDataFrame(rows, BRONZE_DDL).write.mode("append").saveAsTable(cfg.table(T_BRONZE))
    return len(rows)


def test_usgs_connection(cfg: Config) -> str:
    """Quick check for the setup notebook. Free Edition limits outbound internet to trusted domains."""
    day = utc_today() - timedelta(days=1)
    try:
        resp = requests.get(USGS_URL, params=usgs_params(day, cfg), timeout=30)
    except requests.RequestException as exc:
        return f"FAILED: {exc}"
    return f"HTTP {resp.status_code}, {len(resp.content):,} bytes"


# ---------------------------------------------------------------- silver: parse, clean, split

def latest_bronze_in_window(spark, cfg: Config, end_day: date) -> DataFrame:
    """If a day was fetched more than once, keep only the most recent response for it."""
    days = window_days(cfg, end_day)
    newest_first = Window.partitionBy("fetch_date").orderBy(F.col("fetched_at").desc())
    return (spark.table(cfg.table(T_BRONZE))
            .where((F.col("fetch_date") >= F.lit(days[0])) & (F.col("fetch_date") <= F.lit(days[-1])))
            .withColumn("rn", F.row_number().over(newest_first))
            .where(F.col("rn") == 1)
            .drop("rn"))


def parse_features(bronze: DataFrame) -> DataFrame:
    """One row per earthquake feature, with the raw JSON kept for debugging."""
    exploded = (bronze
                .withColumn("doc", F.from_json("payload", USGS_PAYLOAD_SCHEMA))
                .select("fetch_date", "fetched_at", F.explode("doc.features").alias("f")))
    props = F.col("f.properties")
    return exploded.select(
        "fetch_date", "fetched_at",
        F.col("f.id").alias("event_id"),
        F.to_json("f").alias("raw_json"),
        props.getField("time").alias("time_ms"),
        props.getField("updated").alias("updated_ms"),
        props.getField("mag").alias("magnitude"),
        props.getField("magType").alias("mag_type"),
        props.getField("place").alias("place"),
        props.getField("type").alias("event_type"),
        props.getField("status").alias("status"),
        props.getField("tsunami").alias("tsunami"),
        props.getField("sig").alias("sig"),
        props.getField("felt").alias("felt"),
        props.getField("alert").alias("alert"),
        props.getField("net").alias("source_net"),
        F.col("f.geometry.coordinates")[0].alias("longitude"),
        F.col("f.geometry.coordinates")[1].alias("latitude"),
        F.col("f.geometry.coordinates")[2].alias("depth_km"),
    )


def clean_and_split(parsed: DataFrame, run_id: str):
    """Return (staged, rejects).

    Rejects are rows we cannot store at all (no id, no time, impossible coordinates).
    Odd magnitudes and depths are not rejected: the value is blanked and the row gets a quality_flag.
    """
    mag_ok = F.col("magnitude").between(-2, 10)
    depth_ok = F.col("depth_km").between(-5, 800)
    df = (parsed
          .withColumn("event_id", F.trim("event_id"))
          .withColumn("time_utc", F.timestamp_millis("time_ms"))
          .withColumn("updated_utc", F.timestamp_millis("updated_ms"))
          .withColumn("place", F.when(F.trim("place") == "", None).otherwise(F.trim("place")))
          .withColumn("mag_type", F.lower(F.trim("mag_type")))
          .withColumn("event_type", F.lower(F.trim("event_type")))
          .withColumn("source_net", F.lower(F.trim("source_net")))
          .withColumn("reject_reason",
                      F.when(F.col("event_id").isNull() | (F.col("event_id") == ""), "missing_event_id")
                       .when(F.col("time_utc").isNull(), "missing_event_time")
                       .when(F.col("latitude").isNotNull() & ~F.col("latitude").between(-90, 90), "invalid_latitude")
                       .when(F.col("longitude").isNotNull() & ~F.col("longitude").between(-180, 180), "invalid_longitude"))
          .withColumn("quality_flag",
                      F.when(F.col("magnitude").isNotNull() & ~mag_ok, "magnitude_out_of_range")
                       .when(F.col("depth_km").isNotNull() & ~depth_ok, "depth_out_of_range"))
          .withColumn("magnitude", F.when(mag_ok, F.col("magnitude")))
          .withColumn("depth_km", F.when(depth_ok, F.col("depth_km")))
          .withColumn("event_date", F.to_date("time_utc"))
          .withColumn("magnitude_band",
                      F.when(F.col("magnitude") < 4, "under 4")
                       .when(F.col("magnitude") < 5, "4 to 4.9")
                       .when(F.col("magnitude") < 6, "5 to 5.9")
                       .when(F.col("magnitude") < 7, "6 to 6.9")
                       .when(F.col("magnitude") >= 7, "7 and up"))
          .withColumn("depth_class",
                      F.when(F.col("depth_km") < 70, "shallow (<70 km)")
                       .when(F.col("depth_km") < 300, "intermediate (70-300 km)")
                       .when(F.col("depth_km") >= 300, "deep (300+ km)"))
          .withColumn("region",
                      F.when(F.col("place").isNull(), "Unknown")
                       .when(F.instr("place", ",") > 0, F.trim(F.substring_index("place", ",", -1)))
                       .otherwise("Offshore / unspecified")))

    rejects = (df.where(F.col("reject_reason").isNotNull())
               .select(F.lit(run_id).alias("run_id"), F.current_timestamp().alias("rejected_at"),
                       "reject_reason", "event_id", "raw_json"))

    # Several versions of one event can arrive in one batch. Keep the most recently updated.
    newest_version = Window.partitionBy("event_id").orderBy(
        F.col("updated_utc").desc_nulls_last(), F.col("fetched_at").desc())
    staged = (df.where(F.col("reject_reason").isNull())
              .withColumn("rn", F.row_number().over(newest_version))
              .where(F.col("rn") == 1)
              .select(*SILVER_COLUMNS))
    return staged, rejects


def write_stage(spark, cfg: Config, staged: DataFrame, rejects: DataFrame, run_id: str) -> None:
    staged.write.mode("overwrite").saveAsTable(cfg.table(T_STAGING))
    rejects.write.mode("append").saveAsTable(cfg.table(T_REJECTS))


# ---------------------------------------------------------------- quality gate

class Check:
    def __init__(self, name, passed, detail, blocking=True):
        self.name = name
        self.passed = bool(passed)
        self.detail = detail
        self.blocking = blocking

    def __repr__(self):
        return f"Check({self.name}, passed={self.passed}, blocking={self.blocking}, {self.detail})"


def blocking_failures(checks: list) -> list:
    return [c for c in checks if c.blocking and not c.passed]


def run_quality_checks(spark, cfg: Config, run_id: str, end_day: date) -> list:
    checks = []
    bronze = latest_bronze_in_window(spark, cfg, end_day)
    days = window_days(cfg, end_day)

    good_days = bronze.where(F.col("http_status") == 200).select("fetch_date").distinct().count()
    checks.append(Check("window_complete", good_days == len(days),
                        f"{good_days} of {len(days)} days have a successful response"))

    raw_total = bronze.agg(F.coalesce(F.sum("feature_count"), F.lit(0))).first()[0]
    staged = spark.table(cfg.table(T_STAGING))
    staged_rows = staged.count()
    checks.append(Check("staged_rows_present", staged_rows > 0, f"{staged_rows} events staged"))

    rejected = spark.table(cfg.table(T_REJECTS)).where(F.col("run_id") == run_id).count()
    reject_pct = 100.0 * rejected / raw_total if raw_total else 100.0
    checks.append(Check("reject_rate", reject_pct <= cfg.max_reject_pct,
                        f"{rejected} of {raw_total} features rejected ({reject_pct:.2f}%, limit {cfg.max_reject_pct}%)"))

    if staged_rows == 0:
        return checks

    stats = staged.agg(
        F.round(100.0 * F.sum(F.when(F.col("latitude").isNull(), 1).otherwise(0)) / F.count(F.lit(1)), 2)
         .alias("missing_coords_pct"),
        F.round(100.0 * F.sum(F.when(F.col("magnitude").isNull(), 1).otherwise(0)) / F.count(F.lit(1)), 2)
         .alias("missing_mag_pct"),
        F.countDistinct("event_id").alias("distinct_ids"),
        F.expr("(unix_timestamp(current_timestamp()) - unix_timestamp(max(time_utc))) / 86400")
         .alias("newest_age_days"),
    ).first()

    missing_coords = float(stats["missing_coords_pct"])
    checks.append(Check("missing_coordinates", missing_coords <= cfg.max_missing_coords_pct,
                        f"{missing_coords}% missing (limit {cfg.max_missing_coords_pct}%)"))
    missing_mag = float(stats["missing_mag_pct"])
    checks.append(Check("missing_magnitude", missing_mag <= 5.0,
                        f"{missing_mag}% missing (warning above 5%)", blocking=False))
    checks.append(Check("event_ids_unique", stats["distinct_ids"] == staged_rows, "one row per event_id"))
    age = float(stats["newest_age_days"] or 0.0)
    checks.append(Check("feed_fresh", age <= 3, f"newest event is {age:.1f} days old (warning above 3)",
                        blocking=False))
    return checks


def write_checks(spark, cfg: Config, run_id: str, checks: list) -> None:
    rows = [(run_id, utc_now(), c.name, c.passed, c.blocking, c.detail) for c in checks]
    spark.createDataFrame(rows, DQ_DDL).write.mode("append").saveAsTable(cfg.table(T_DQ))


# ---------------------------------------------------------------- silver: merge

def merge_into_silver(spark, cfg: Config) -> dict:
    """Idempotent upsert. A stored event is only replaced by a version that is at least as recent."""
    if TABLE_FORMAT != "DELTA":
        raise RuntimeError("MERGE needs Delta tables")
    set_clause = ", ".join(f"{c} = s.{c}" for c in SILVER_COLUMNS if c != "event_id")
    set_clause += ", loaded_at = current_timestamp()"
    insert_cols = ", ".join(SILVER_COLUMNS + ["loaded_at"])
    insert_vals = ", ".join([f"s.{c}" for c in SILVER_COLUMNS] + ["current_timestamp()"])
    result = spark.sql(f"""
        MERGE INTO {cfg.table(T_SILVER)} AS t
        USING {cfg.table(T_STAGING)} AS s
        ON t.event_id = s.event_id
        WHEN MATCHED AND (t.updated_utc IS NULL OR s.updated_utc >= t.updated_utc) THEN
          UPDATE SET {set_clause}
        WHEN NOT MATCHED THEN
          INSERT ({insert_cols}) VALUES ({insert_vals})
    """).first()
    return result.asDict() if result else {}


# ---------------------------------------------------------------- gold: dashboard tables

def build_gold(spark, cfg: Config) -> None:
    s = cfg.table(T_SILVER)
    statements = {
        "gold_daily_summary": f"""
            SELECT event_date, COUNT(*) AS events,
                   SUM(CASE WHEN magnitude >= 5 THEN 1 ELSE 0 END) AS m5_plus,
                   ROUND(AVG(magnitude), 2) AS avg_magnitude,
                   MAX(magnitude) AS max_magnitude,
                   SUM(COALESCE(tsunami, 0)) AS tsunami_flags
            FROM {s} GROUP BY event_date""",
        "gold_region_summary": f"""
            SELECT region, COUNT(*) AS events, MAX(magnitude) AS max_magnitude,
                   ROUND(AVG(depth_km), 1) AS avg_depth_km
            FROM {s} WHERE region IS NOT NULL GROUP BY region""",
        "gold_magnitude_summary": f"""
            SELECT magnitude_band, COUNT(*) AS events, ROUND(AVG(depth_km), 1) AS avg_depth_km
            FROM {s} WHERE magnitude_band IS NOT NULL GROUP BY magnitude_band""",
        "gold_events_last_30_days": f"""
            SELECT event_id, time_utc, latitude, longitude, depth_km, magnitude, place, region,
                   magnitude_band, depth_class
            FROM {s}
            WHERE time_utc >= current_timestamp() - INTERVAL 30 DAYS AND latitude IS NOT NULL""",
    }
    for name, query in statements.items():
        spark.sql(f"CREATE OR REPLACE TABLE {cfg.table(name)} AS {query}")

    # Only rebuilt after a successful run, so the dashboard shows when data was last refreshed.
    spark.sql(f"""
        CREATE OR REPLACE TABLE {cfg.table('gold_pipeline_health')} AS
        SELECT (SELECT MAX(fetched_at) FROM {cfg.table(T_BRONZE)}) AS last_fetch_at,
               (SELECT MAX(event_date) FROM {s}) AS latest_event_date,
               (SELECT COUNT(*) FROM {s}) AS total_events,
               (SELECT MAX(checked_at) FROM {cfg.table(T_DQ)}) AS last_quality_check_at,
               current_timestamp() AS refreshed_at""")
