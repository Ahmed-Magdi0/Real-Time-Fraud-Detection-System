# Real-Time Fraud Detection System

A fraud detection pipeline built with Kafka, Spark Structured Streaming, Redis, and FastAPI — all running locally via Docker Compose, no cloud dependencies.

The core idea is a two-path architecture: one path handles the actual scoring decision in under 15ms, and a separate background process keeps the feature store fresh using Spark. Mixing those two things up is where a lot of fraud detection designs go wrong, so keeping them cleanly separated was the main design priority here.

```
Transaction arrives at FastAPI
    │
    ├─► Written to Kafka immediately (audit trail)
    │
    ├─► Redis lookup — grab pre-computed features:
    │     velocity_5min, tx_count, avg_amount, last_country
    │
    └─► Rules engine → APPROVE / REVIEW / REJECT  (~5–15 ms total)


Meanwhile, in the background:
    Spark reads the same Kafka topic → computes rolling windows → writes back to Redis every ~5s
```

Spark never sits in the scoring path. Its only job is keeping Redis accurate so the next decision has fresh numbers.

---

## Stack

- **FastAPI** — scoring API (System 1)
- **Apache Kafka** — event log for all incoming transactions
- **Apache Spark Structured Streaming** — rolling window feature computation (System 2)
- **Redis** — feature store; pre-computed summaries per user
- **Docker Compose** — everything runs on-prem, single machine

---

## Project Structure

```
.
├── docker-compose.yml
├── fastapi/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py                  ← scoring path
├── spark-app/
│   ├── job.py                   ← Spark streaming job
│   └── requirements.txt
├── notebooks/
│   └── fraud_exploration.ipynb
└── simulate_transactions.py     ← sends fake traffic for testing
```

---

## Getting Started

```bash
# bring everything up
docker compose up -d

# give Kafka and Spark ~30 seconds to initialize, then check
curl http://localhost:8000/health

# score a transaction
curl -X POST http://localhost:8000/score \
  -H "Content-Type: application/json" \
  -d '{
    "user_id":     "user_0001",
    "amount":      250,
    "currency":    "USD",
    "country":     "EG",
    "merchant_id": "merchant_001",
    "card_type":   "credit"
  }'

# run the load simulator (200 transactions at 10/s)
pip install requests
python simulate_transactions.py --rate 10 --count 200
```

---

## Service Ports

| Service         | Port  |
|-----------------|-------|
| FastAPI docs    | 8000  |
| Kafka UI        | 8090  |
| Spark Master UI | 8085  |
| Jupyter Lab     | 8888  |

---

## API

### `POST /score`

```json
{
  "user_id":     "user_0042",
  "amount":      350.00,
  "currency":    "USD",
  "country":     "EG",
  "merchant_id": "merchant_007",
  "card_type":   "credit"
}
```

Response:

```json
{
  "transaction_id": "3fa85f64-...",
  "user_id":        "user_0042",
  "score":          30,
  "decision":       "REVIEW",
  "flags":          ["AMOUNT_SPIKE:350>70"],
  "latency_ms":     4.21,
  "timestamp":      "2024-01-15T12:34:56Z"
}
```

### `GET /features/{user_id}`

Returns whatever Redis currently holds for that user — useful for debugging stale features.

### `GET /health`

Checks API, Kafka, and Redis connectivity.

---

## Rules Engine

Scoring is additive — each triggered rule adds points, and the final score determines the decision.

| Rule               | Points | Condition                               |
|--------------------|--------|-----------------------------------------|
| High-risk country  | +30    | Country in {NG, RU, KP, IR}            |
| Country mismatch   | +20    | Current country ≠ last seen country     |
| Velocity spike     | +25    | 5-min spend > $5,000                    |
| High TX count      | +15    | More than 20 transactions in last hour  |
| Amount spike       | +10    | Amount > 5× user's average             |

- Score ≥ 70 → **REJECT**
- Score ≥ 40 → **REVIEW**
- Score < 40 → **APPROVE**

---

## What Spark Computes (System 2)

Spark reads from the `transactions` topic and writes these fields to Redis under `features:{user_id}`, refreshed roughly every 5 seconds:

| Field            | Window | What it tracks                    |
|------------------|--------|-----------------------------------|
| `velocity_5min`  | 5 min  | Total spend                       |
| `tx_count`       | 1 hr   | Transaction count                 |
| `avg_amount`     | 1 hr   | Average transaction size          |
| `last_country`   | 1 hr   | Most recent country seen          |
