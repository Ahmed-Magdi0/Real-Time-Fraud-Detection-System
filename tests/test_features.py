import json
from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession

import job
import main


@pytest.fixture(scope="module")
def spark():
    # A non-UTC session timezone, so a parsing mistake shows up as shifted minutes
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "Africa/Cairo")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def run_job(spark, *events):
    rows = [
        (json.dumps({"user_id": user, "amount": amount, "country": country, "timestamp": ts}),)
        for user, amount, country, ts in events
    ]
    txs = job.parse_transactions(spark.createDataFrame(rows, "value string"))
    job.write_buckets(job.minute_buckets(txs), 0)


def features_at(monkeypatch, clock, user="u1"):
    now = datetime.fromisoformat(clock).replace(tzinfo=timezone.utc).timestamp()
    monkeypatch.setattr(main.time, "time", lambda: now)
    return main.load_features(user)


def test_velocity_spans_five_minute_boundary(spark, store, monkeypatch):
    run_job(spark,
            ("u1", 4900.0, "EG", "2026-06-01T12:04:50.000001Z"),
            ("u1", 200.0, "EG", "2026-06-01T12:05:05.000001Z"))
    assert features_at(monkeypatch, "2026-06-01T12:05:10")["velocity_5min"] == 5100.0


def test_velocity_drops_to_zero_when_user_goes_quiet(spark, store, monkeypatch):
    run_job(spark, ("u1", 4900.0, "EG", "2026-06-01T12:01:00.000001Z"))
    features = features_at(monkeypatch, "2026-06-01T12:30:00")
    assert features["velocity_5min"] == 0
    assert features["tx_count"] == 1
    assert features_at(monkeypatch, "2026-06-01T13:30:00") == {}


def test_last_country_follows_event_time(spark, store, monkeypatch):
    run_job(spark,
            ("u1", 5.0, "EG", "2026-06-01T12:00:09.000001Z"),
            ("u1", 5.0, "RU", "2026-06-01T12:00:01.000001Z"))
    assert features_at(monkeypatch, "2026-06-01T12:00:20")["last_country"] == "EG"


def test_timestamp_without_microseconds(spark, store, monkeypatch):
    run_job(spark, ("u1", 5.0, "EG", "2026-06-01T12:00:09Z"))
    assert features_at(monkeypatch, "2026-06-01T12:00:20")["tx_count"] == 1


def test_average_covers_the_hour(spark, store, monkeypatch):
    run_job(spark,
            ("u1", 100.0, "EG", "2026-06-01T12:00:00Z"),
            ("u1", 300.0, "EG", "2026-06-01T12:40:00Z"),
            ("u2", 999.0, "EG", "2026-06-01T12:40:00Z"))
    assert features_at(monkeypatch, "2026-06-01T12:45:00")["avg_amount"] == 200.0
