"""Tests for the notebook logic, run on a local Spark session.

    python -m pytest -q                      # Delta-free run (works in restricted sandboxes)
    EQ_USE_DELTA=1 python -m pytest -q       # full run with Delta, which needs internet to download Delta jars

The MERGE and gold-table tests need Delta, so they are skipped unless EQ_USE_DELTA=1.
"""
import importlib.util
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
import requests
from pyspark.sql import SparkSession

USE_DELTA = os.environ.get("EQ_USE_DELTA") == "1"
needs_delta = pytest.mark.skipif(not USE_DELTA, reason="needs Delta: run with EQ_USE_DELTA=1")

LIB = Path(__file__).resolve().parents[1] / "notebooks" / "00_lib.py"
_spec = importlib.util.spec_from_file_location("eq_lib", LIB)
lib = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(lib)
lib.TABLE_FORMAT = "DELTA" if USE_DELTA else "PARQUET"

END_DAY = date(2026, 12, 29)
DAY_MS = 1798502400000  # 2026-12-29T00:00:00Z
T0 = datetime(2026, 12, 29, 3, 0)


def feature(event_id, *, mag=4.5, time_ms=DAY_MS + 3_600_000, updated_ms=None,
            place="12 km N of Lata, Indonesia", lat=0.5, lon=126.1, depth=33.0):
    return {
        "type": "Feature",
        "id": event_id,
        "geometry": {"type": "Point", "coordinates": [lon, lat, depth]},
        "properties": {
            "mag": mag, "magType": "mb", "time": time_ms, "updated": updated_ms or time_ms,
            "place": place, "type": "earthquake", "status": "reviewed", "tsunami": 0,
            "sig": 300, "felt": None, "alert": None, "net": "us",
        },
    }


def payload(*features):
    return json.dumps({"type": "FeatureCollection", "features": list(features)})


def bronze_row(day, run_id, features, fetched_at):
    return (day, fetched_at, run_id, 200, len(features), payload(*features))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    builder = (SparkSession.builder.master("local[2]").appName("earthquake-tests")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.ui.enabled", "false"))
    if USE_DELTA:
        from delta import configure_spark_with_delta_pip
        builder = configure_spark_with_delta_pip(builder)
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def cfg(spark):
    cfg = lib.Config(catalog="spark_catalog", schema="eq_test", lookback_days=2)
    spark.sql("DROP SCHEMA IF EXISTS spark_catalog.eq_test CASCADE")
    lib.ensure_tables(spark, cfg)
    return cfg


def run_stages(spark, cfg, run_id, end_day, publish=USE_DELTA):
    """The job's steps in order: stage, quality gate, then merge and gold only if the gate passed."""
    bronze = lib.latest_bronze_in_window(spark, cfg, end_day)
    staged, rejects = lib.clean_and_split(lib.parse_features(bronze), run_id)
    lib.write_stage(spark, cfg, staged, rejects, run_id)
    checks = lib.run_quality_checks(spark, cfg, run_id, end_day)
    lib.write_checks(spark, cfg, run_id, checks)
    if publish and not lib.blocking_failures(checks):
        lib.merge_into_silver(spark, cfg)
        lib.build_gold(spark, cfg)
    return checks


def staged_by_id(spark, cfg):
    return {r.event_id: r for r in spark.table(cfg.table(lib.T_STAGING)).collect()}


def silver_by_id(spark, cfg):
    return {r.event_id: r for r in spark.table(cfg.table(lib.T_SILVER)).collect()}


# ---------------------------------------------------------------- fetch (no Spark needed)

class FakeResponse:
    def __init__(self, status, text=""):
        self.status_code = status
        self.text = text
        self.content = text.encode("utf-8")


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append(params)
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_fetch_retries_temporary_errors_then_succeeds():
    session = FakeSession([FakeResponse(503), requests.ConnectionError("reset"),
                           FakeResponse(200, payload(feature("a")))])
    sleeps = []
    _, count = lib.fetch_usgs_day(date(2026, 12, 28), lib.Config(), session=session, sleep=sleeps.append)
    assert count == 1
    assert sleeps == [2, 4]


def test_fetch_does_not_retry_client_errors():
    session = FakeSession([FakeResponse(400)])
    with pytest.raises(lib.FetchError, match="not retrying"):
        lib.fetch_usgs_day(date(2026, 12, 28), lib.Config(), session=session, sleep=lambda s: None)
    assert len(session.calls) == 1


def test_fetch_rejects_responses_that_are_not_geojson():
    session = FakeSession([FakeResponse(200, json.dumps({"type": "Error"}))])
    with pytest.raises(lib.FetchError, match="FeatureCollection"):
        lib.fetch_usgs_day(date(2026, 12, 28), lib.Config(), session=session, sleep=lambda s: None)


# ---------------------------------------------------------------- silver staging and quality gate

def test_bad_features_are_rejected_with_a_reason_and_a_few_are_tolerated(spark, cfg):
    good = [feature(f"g{i}") for i in range(40)]
    broken = feature("broken", time_ms=None)
    lib.write_bronze(spark, cfg, [bronze_row(date(2026, 12, 28), "r1", [], T0),
                                  bronze_row(END_DAY, "r1", good + [broken], T0)])
    checks = run_stages(spark, cfg, "r1", END_DAY, publish=False)

    assert not lib.blocking_failures(checks)
    reasons = [r.reject_reason for r in
               spark.table(cfg.table(lib.T_REJECTS)).where("run_id = 'r1'").collect()]
    assert reasons == ["missing_event_time"]
    assert len(staged_by_id(spark, cfg)) == 40


def test_odd_magnitude_is_blanked_and_flagged_not_rejected(spark, cfg):
    lib.write_bronze(spark, cfg, [bronze_row(date(2026, 12, 28), "r1", [], T0),
                                  bronze_row(END_DAY, "r1", [feature("weird", mag=99.0)], T0)])
    run_stages(spark, cfg, "r1", END_DAY, publish=False)
    row = staged_by_id(spark, cfg)["weird"]
    assert row.magnitude is None
    assert row.quality_flag == "magnitude_out_of_range"


def test_latest_fetch_of_a_day_replaces_the_earlier_one(spark, cfg):
    lib.write_bronze(spark, cfg, [
        bronze_row(date(2026, 12, 28), "r1", [feature("x1")], T0),
        bronze_row(END_DAY, "r1", [feature("e3", mag=6.1)], T0),
        bronze_row(END_DAY, "r1", [feature("e3", mag=6.4)], T0 + timedelta(hours=1)),
    ])
    checks = run_stages(spark, cfg, "r1", END_DAY, publish=False)

    assert not lib.blocking_failures(checks)
    assert staged_by_id(spark, cfg)["e3"].magnitude == 6.4


def test_gate_blocks_publishing_when_a_day_is_missing(spark, cfg):
    lib.write_bronze(spark, cfg, [bronze_row(END_DAY, "r1", [feature("e1")], T0)])
    checks = run_stages(spark, cfg, "r1", END_DAY, publish=False)

    failed = {c.name for c in lib.blocking_failures(checks)}
    assert "window_complete" in failed


def test_healthy_window_passes_every_blocking_check(spark, cfg):
    lib.write_bronze(spark, cfg, [
        bronze_row(date(2026, 12, 28), "r1", [feature("e1"), feature("e2", mag=2.9)], T0),
        bronze_row(END_DAY, "r1", [feature("e3", mag=6.1, lat=-54.0, lon=-68.0, depth=520.0)], T0),
    ])
    checks = run_stages(spark, cfg, "r1", END_DAY, publish=False)
    assert lib.blocking_failures(checks) == []
    assert {c.name for c in checks} >= {"window_complete", "reject_rate", "missing_coordinates",
                                        "event_ids_unique", "feed_fresh"}


# ---------------------------------------------------------------- Delta: merge and gold

@needs_delta
def test_end_to_end_run_publishes_gold_tables(spark, cfg):
    lib.write_bronze(spark, cfg, [
        bronze_row(date(2026, 12, 28), "r1", [
            feature("e1", mag=4.5),
            feature("e2", mag=2.9, place="Off the coast of Oregon", lat=44.0, lon=-125.0, depth=8.0),
        ], T0),
        bronze_row(END_DAY, "r1", [
            feature("e3", mag=6.1, place="40 km W of Ushuaia, Argentina", lat=-54.0, lon=-68.0, depth=520.0),
        ], T0),
    ])
    checks = run_stages(spark, cfg, "r1", END_DAY, publish=True)

    assert not lib.blocking_failures(checks)
    assert set(silver_by_id(spark, cfg)) == {"e1", "e2", "e3"}
    regions = {r.region: r.events for r in spark.table(cfg.table("gold_region_summary")).collect()}
    assert regions == {"Indonesia": 1, "Offshore / unspecified": 1, "Argentina": 1}
    assert spark.table(cfg.table("gold_pipeline_health")).count() == 1


@needs_delta
def test_merge_never_rolls_an_event_back_to_an_older_version(spark, cfg):
    newer = feature("e1", mag=5.0, updated_ms=DAY_MS + 2_000_000)
    older = feature("e1", mag=3.0, updated_ms=DAY_MS + 1_000_000)
    lib.write_bronze(spark, cfg, [bronze_row(date(2026, 12, 28), "r1", [newer], T0),
                                  bronze_row(END_DAY, "r1", [], T0)])
    run_stages(spark, cfg, "r1", END_DAY, publish=True)
    assert silver_by_id(spark, cfg)["e1"].magnitude == 5.0

    later = T0 + timedelta(hours=2)
    lib.write_bronze(spark, cfg, [bronze_row(date(2026, 12, 28), "r2", [older], later),
                                  bronze_row(END_DAY, "r2", [], later)])
    run_stages(spark, cfg, "r2", END_DAY, publish=True)
    assert silver_by_id(spark, cfg)["e1"].magnitude == 5.0
