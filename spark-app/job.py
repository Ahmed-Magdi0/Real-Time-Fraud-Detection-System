"""
System 2 — Background Feature Engine  (Spark Structured Streaming)
Reads the raw transaction stream from Kafka, computes rolling-window
aggregates, and writes updated feature vectors back to Redis every few seconds.

Lag vs live stream: ~2–10 seconds (one micro-batch interval).
"""

import os
import json
import redis
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType,
)

# ─── Config ───────────────────────────────────────────────────────────────────
KAFKA_BROKER  = os.getenv("KAFKA_BROKER",  "kafka1:29092")
REDIS_HOST    = os.getenv("REDIS_HOST",    "redis")
REDIS_PORT    = int(os.getenv("REDIS_PORT", 6379))
KAFKA_TOPIC   = "transactions"
TRIGGER_SEC   = 5          # micro-batch interval in seconds

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Spark session ────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("FraudFeatureEngine")
    .config("spark.sql.shuffle.partitions", "4")   # small cluster — keep it tight
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ─── Schema of the JSON payload published by FastAPI ──────────────────────────
TX_SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("user_id",        StringType()),
    StructField("amount",         DoubleType()),
    StructField("currency",       StringType()),
    StructField("country",        StringType()),
    StructField("merchant_id",    StringType()),
    StructField("card_type",      StringType()),
    StructField("timestamp",      StringType()),   # ISO-8601 string
])

# ─── Read from Kafka ───────────────────────────────────────────────────────────
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKER)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

# Parse JSON value → columns
txs = (
    raw
    .select(F.from_json(F.col("value").cast("string"), TX_SCHEMA).alias("d"))
    .select("d.*")
    .withColumn("event_time",
                F.to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"))
    .withWatermark("event_time", "2 minutes")   # tolerate late arrivals up to 2 min
)

# ─── Rolling-window aggregations ──────────────────────────────────────────────

# 5-minute spend velocity  (sum of amounts)
velocity_5min = (
    txs.groupBy(
        F.window("event_time", "5 minutes"),
        "user_id",
    )
    .agg(F.sum("amount").alias("velocity_5min"))
    .select("user_id", "velocity_5min")
)

# 1-hour transaction count
tx_count_1hr = (
    txs.groupBy(
        F.window("event_time", "1 hour"),
        "user_id",
    )
    .agg(F.count("*").alias("tx_count"))
    .select("user_id", "tx_count")
)

# 1-hour rolling average amount  +  last country seen
stats_1hr = (
    txs.groupBy(
        F.window("event_time", "1 hour"),
        "user_id",
    )
    .agg(
        F.avg("amount").alias("avg_amount"),
        F.last("country").alias("last_country"),
    )
    .select("user_id", "avg_amount", "last_country")
)

# ─── Writer: push each micro-batch to Redis ───────────────────────────────────

def write_velocity_5min(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pipe = r.pipeline()
    for row in rows:
        key = f"features:{row['user_id']}"
        pipe.hset(key, "velocity_5min", round(float(row["velocity_5min"]), 2))
        pipe.expire(key, 7200)   # 2-hour TTL
    pipe.execute()
    log.info("[batch %d] velocity_5min → wrote %d users to Redis", batch_id, len(rows))


def write_tx_count_1hr(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pipe = r.pipeline()
    for row in rows:
        key = f"features:{row['user_id']}"
        pipe.hset(key, "tx_count", int(row["tx_count"]))
        pipe.expire(key, 7200)
    pipe.execute()
    log.info("[batch %d] tx_count_1hr → wrote %d users to Redis", batch_id, len(rows))


def write_stats_1hr(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pipe = r.pipeline()
    for row in rows:
        key = f"features:{row['user_id']}"
        pipe.hset(key, "avg_amount",   round(float(row["avg_amount"]), 2))
        pipe.hset(key, "last_country", str(row["last_country"]))
        pipe.expire(key, 7200)
    pipe.execute()
    log.info("[batch %d] stats_1hr → wrote %d users to Redis", batch_id, len(rows))


# ─── Start queries ─────────────────────────────────────────────────────────────
q1 = (
    velocity_5min.writeStream
    .outputMode("update")
    .foreachBatch(write_velocity_5min)
    .trigger(processingTime=f"{TRIGGER_SEC} seconds")
    .option("checkpointLocation", "/tmp/checkpoints/velocity_5min")
    .start()
)

q2 = (
    tx_count_1hr.writeStream
    .outputMode("update")
    .foreachBatch(write_tx_count_1hr)
    .trigger(processingTime=f"{TRIGGER_SEC} seconds")
    .option("checkpointLocation", "/tmp/checkpoints/tx_count_1hr")
    .start()
)

q3 = (
    stats_1hr.writeStream
    .outputMode("update")
    .foreachBatch(write_stats_1hr)
    .trigger(processingTime=f"{TRIGGER_SEC} seconds")
    .option("checkpointLocation", "/tmp/checkpoints/stats_1hr")
    .start()
)

log.info("🚀 Spark Structured Streaming started — 3 queries running")
log.info("   kafka=%s  topic=%s  redis=%s:%d", KAFKA_BROKER, KAFKA_TOPIC, REDIS_HOST, REDIS_PORT)

# Block until all queries terminate (or fail)
spark.streams.awaitAnyTermination()
