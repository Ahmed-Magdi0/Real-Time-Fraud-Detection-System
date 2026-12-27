"""
System 1 — Scoring Path  (FastAPI + Redis + Kafka)
Total latency target: ~5–15 ms per transaction
"""

import os
import json
import uuid
import time
import socket
import logging
import threading
from contextlib import asynccontextmanager
from datetime import datetime

import redis
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field, field_validator
from kafka import KafkaProducer
from kafka.errors import KafkaError

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Config ───────────────────────────────────────────────────────────────────
KAFKA_BROKER  = os.getenv("KAFKA_BROKER",  "localhost:9092")
REDIS_HOST    = os.getenv("REDIS_HOST",    "localhost")
REDIS_PORT    = int(os.getenv("REDIS_PORT", 6379))
KAFKA_TOPIC   = "transactions"

# ─── Clients ──────────────────────────────────────────────────────────────────
redis_client = redis.Redis(
    host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
    socket_connect_timeout=0.5, socket_timeout=0.5,
)

def get_kafka_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",           # durable write – wait for leader ack
        retries=3,
        request_timeout_ms=5_000,
        delivery_timeout_ms=15_000,
        max_block_ms=200,     # send() runs inside the request, don't let it wait
    )

producer: KafkaProducer | None = None
stopping = threading.Event()

def connect_producer():
    """Runs in a background thread so requests never wait for Kafka to come up."""
    global producer
    while not stopping.is_set():
        try:
            p = get_kafka_producer()
        except KafkaError as exc:
            log.warning("Kafka not ready yet: %s", exc)
            stopping.wait(2)
            continue
        producer = p
        log.info("Kafka producer connected to %s", KAFKA_BROKER)
        return

def publish(payload: dict):
    tx_id = payload["transaction_id"]
    if producer is None:
        log.error("Kafka unavailable, tx=%s not published", tx_id)
        return
    try:
        future = producer.send(KAFKA_TOPIC, value=payload)
    except KafkaError as exc:
        log.error("Kafka send failed, tx=%s: %s", tx_id, exc)
        return
    future.add_errback(lambda exc: log.error("Kafka delivery failed, tx=%s: %s", tx_id, exc))

def kafka_reachable() -> bool:
    if producer is None:
        return False
    host, port = KAFKA_BROKER.rsplit(":", 1)
    try:
        socket.create_connection((host, int(port)), timeout=1).close()
        return True
    except OSError:
        return False

# ─── App ──────────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(_: FastAPI):
    threading.Thread(target=connect_producer, daemon=True).start()
    yield
    stopping.set()
    if producer:
        try:
            producer.close(timeout=5)
        except KafkaError as exc:
            log.error("Unsent transactions dropped on shutdown: %s", exc)

app = FastAPI(
    title="Fraud Detection API",
    description="Real-time transaction scoring — System 1 (FastAPI + Redis + Kafka)",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Schemas ──────────────────────────────────────────────────────────────────
class Transaction(BaseModel):
    user_id:     str   = Field(..., example="user_42")
    amount:      float = Field(..., gt=0, example=250.0)
    currency:    str   = Field("USD", example="USD")
    country:     str   = Field(..., example="EG")
    merchant_id: str   = Field(..., example="merchant_007")
    card_type:   str   = Field("credit", example="credit")

    @field_validator("country")
    @classmethod
    def upper_country(cls, value: str) -> str:
        return value.strip().upper()

class ScoreResponse(BaseModel):
    transaction_id: str
    user_id:        str
    score:          int
    decision:       str          # APPROVE | REVIEW | REJECT
    flags:          list[str]
    latency_ms:     float
    timestamp:      str

# ─── Rules Engine ─────────────────────────────────────────────────────────────
HIGH_RISK_COUNTRIES = {"NG", "RU", "KP", "IR"}
MAX_VELOCITY_5MIN   = 5_000.0   # USD
MAX_TX_COUNT_1HR    = 20
REVIEW_SCORE        = 40
REJECT_SCORE        = 70

def score_transaction(tx: Transaction, features: dict) -> tuple[int, list[str]]:
    """
    Additive rules engine.
    Returns (score 0-100, list_of_triggered_flags).
    """
    score = 0
    flags: list[str] = []

    # ── Rule 1: high-risk country ──────────────────────────────────────────
    if tx.country in HIGH_RISK_COUNTRIES:
        score += 30
        flags.append(f"HIGH_RISK_COUNTRY:{tx.country}")

    # ── Rule 2: country mismatch vs last seen ──────────────────────────────
    last_country = features.get("last_country", "")
    if last_country and last_country != tx.country:
        score += 20
        flags.append(f"COUNTRY_MISMATCH:{last_country}->{tx.country}")

    # ── Rule 3: velocity — 5-min spend ────────────────────────────────────
    v5 = features.get("velocity_5min", 0)
    if v5 + tx.amount > MAX_VELOCITY_5MIN:
        score += 25
        flags.append(f"VELOCITY_5MIN:{v5 + tx.amount:.0f}>{MAX_VELOCITY_5MIN}")

    # ── Rule 4: transaction count in last hour ─────────────────────────────
    tx_count = features.get("tx_count", 0)
    if tx_count >= MAX_TX_COUNT_1HR:
        score += 15
        flags.append(f"TX_COUNT_1HR:{tx_count}>={MAX_TX_COUNT_1HR}")

    # ── Rule 5: large amount vs personal average ───────────────────────────
    avg_amount = features.get("avg_amount", 0)
    if avg_amount > 0 and tx.amount > avg_amount * 5:
        score += 10
        flags.append(f"AMOUNT_SPIKE:{tx.amount:.0f}>{avg_amount * 5:.0f}")

    # A high-risk country always gets a manual look, even with nothing else flagged
    if tx.country in HIGH_RISK_COUNTRIES:
        score = max(score, REVIEW_SCORE)

    return min(score, 100), flags


def decide(score: int) -> str:
    if score >= REJECT_SCORE:
        return "REJECT"
    if score >= REVIEW_SCORE:
        return "REVIEW"
    return "APPROVE"

# ─── Features ─────────────────────────────────────────────────────────────────
def load_features(user_id: str) -> dict:
    """
    Add up the per-minute buckets Spark keeps in Redis.
    The current minute is still filling, so one extra bucket is read to cover
    the full 5 minutes / 1 hour.
    """
    minute = int(time.time() // 60)
    keys = [f"bucket:{user_id}:{minute - i}" for i in range(61)]
    # (minutes ago, bucket), newest first
    buckets = [(i, json.loads(raw)) for i, raw in enumerate(redis_client.mget(keys)) if raw]
    if not buckets:
        return {}

    spend    = sum(b["spend"] for _, b in buckets)
    tx_count = sum(b["tx_count"] for _, b in buckets)
    return {
        "velocity_5min": round(sum(b["spend"] for i, b in buckets if i <= 5), 2),
        "tx_count":      tx_count,
        "avg_amount":    round(spend / tx_count, 2),
        "last_country":  buckets[0][1]["last_country"],
    }

# ─── Endpoints ────────────────────────────────────────────────────────────────
@app.post("/score", response_model=ScoreResponse)
def score(tx: Transaction):
    t0 = time.perf_counter()

    tx_id = str(uuid.uuid4())
    ts    = datetime.utcnow().isoformat() + "Z"

    # ── Step 1: publish to Kafka (durable record / audit log) ─────────────
    payload = {**tx.model_dump(), "transaction_id": tx_id, "timestamp": ts}
    publish(payload)

    # ── Step 2: read pre-computed features from Redis (1-2 ms) ────────────
    try:
        features = load_features(tx.user_id)
    except Exception as exc:
        log.warning("Redis read failed: %s", exc)
        features = {}

    # ── Step 3: rules engine ──────────────────────────────────────────────
    score_val, flags = score_transaction(tx, features)
    decision         = decide(score_val)

    latency = round((time.perf_counter() - t0) * 1000, 2)
    log.info("tx=%s user=%s score=%d decision=%s latency=%.2fms",
             tx_id, tx.user_id, score_val, decision, latency)

    return ScoreResponse(
        transaction_id=tx_id,
        user_id=tx.user_id,
        score=score_val,
        decision=decision,
        flags=flags,
        latency_ms=latency,
        timestamp=ts,
    )


@app.get("/features/{user_id}")
def get_features(user_id: str):
    """Return the features the rules engine would use for this user right now."""
    data = load_features(user_id)
    if not data:
        raise HTTPException(status_code=404, detail=f"No features found for user '{user_id}'")
    return {"user_id": user_id, "features": data}


@app.get("/health")
def health():
    status: dict = {"api": "ok", "kafka": "unknown", "redis": "unknown"}
    try:
        redis_client.ping()
        status["redis"] = "ok"
    except Exception:
        status["redis"] = "error"
    status["kafka"] = "ok" if kafka_reachable() else "error"
    return status


@app.get("/")
def root():
    return {
        "service": "Fraud Detection API — System 1",
        "docs": "/docs",
        "health": "/health",
    }

