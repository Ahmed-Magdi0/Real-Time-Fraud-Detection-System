"""
System 2 — Background Feature Engine  (Spark Structured Streaming)
Reads the raw transaction stream from Kafka, totals it per user per minute,
and writes the totals to Redis. The API adds up the minutes it needs at request
time, so its 5-minute and 1-hour windows keep moving between Spark batches.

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
    StringType, DoubleType,
)

# ─── Config ───────────────────────────────────────────────────────────────────
KAFKA_BROKER   = os.getenv("KAFKA_BROKER",  "kafka1:29092")
REDIS_HOST     = os.getenv("REDIS_HOST",    "redis")
REDIS_PORT     = int(os.getenv("REDIS_PORT", 6379))
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints")
KAFKA_TOPIC    = "transactions"
TRIGGER_SEC    = 5          # micro-batch interval in seconds
BUCKET_TTL_SEC = 7200

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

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


def parse_transactions(raw):
    return (
        raw
        .select(F.from_json(F.col("value").cast("string"), TX_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
    )


def minute_buckets(txs):
    return (
        txs.groupBy(F.window("event_time", "1 minute"), "user_id")
        .agg(
            F.sum("amount").alias("spend"),
            F.count("*").alias("tx_count"),
            # last() depends on arrival order, max_by goes by the event's own time
            F.max_by("country", "event_time").alias("last_country"),
        )
        .select(
            "user_id",
            (F.unix_timestamp("window.start") / 60).cast("long").alias("minute"),
            "spend", "tx_count", "last_country",
        )
    )


def write_buckets(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pipe = r.pipeline()
    for row in rows:
        bucket = {
            "spend":        round(row["spend"], 2),
            "tx_count":     row["tx_count"],
            "last_country": row["last_country"],
        }
        pipe.set(f"bucket:{row['user_id']}:{row['minute']}", json.dumps(bucket), ex=BUCKET_TTL_SEC)
    pipe.execute()
    log.info("[batch %d] wrote %d minute buckets to Redis", batch_id, len(rows))


def main():
    spark = (
        SparkSession.builder
        .appName("FraudFeatureEngine")
        .config("spark.sql.shuffle.partitions", "4")   # small cluster — keep it tight
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Replaying old messages is safe: a bucket is overwritten with the same totals
    # and the API ignores minutes outside its window.
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # tolerate late arrivals up to 2 min
    txs = parse_transactions(raw).withWatermark("event_time", "2 minutes")

    query = (
        minute_buckets(txs).writeStream
        .outputMode("update")
        .foreachBatch(write_buckets)
        .trigger(processingTime=f"{TRIGGER_SEC} seconds")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/minute_buckets")
        .start()
    )
    log.info("Streaming started: kafka=%s topic=%s redis=%s:%d",
             KAFKA_BROKER, KAFKA_TOPIC, REDIS_HOST, REDIS_PORT)
    query.awaitTermination()


if __name__ == "__main__":
    main()
