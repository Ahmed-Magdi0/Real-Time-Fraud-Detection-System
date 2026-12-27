# Real-Time Fraud Detection System

A fraud detection pipeline built with Kafka, Spark Structured Streaming, Redis, and FastAPI. Everything runs locally with Docker Compose.

Scoring and feature computation are kept separate. FastAPI makes the decision, aiming for under 15 ms, while Spark keeps the feature store fresh in the background.

```
Transaction arrives at FastAPI
    │
    ├─► Queued to Kafka (audit trail)
    │
    ├─► Redis lookup, adding up the user's per-minute totals:
    │     velocity_5min, tx_count, avg_amount, last_country
    │
    └─► Rules engine → APPROVE / REVIEW / REJECT  (~5–15 ms total)


Meanwhile, in the background:
    Spark reads the same Kafka topic → totals each user's minute → writes back to Redis every ~5s
```

Spark is never in the scoring path, so features trail the live stream by a few seconds. If Kafka is down the API still scores; it logs the transactions it couldn't publish.

---

## Stack

- **FastAPI** — scoring API (System 1)
- **Apache Kafka** — event log for all incoming transactions
- **Apache Spark Structured Streaming** — per-minute totals for each user (System 2)
- **Redis** — feature store, one small key per user per minute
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
├── tests/
├── requirements-dev.txt
└── simulate_transactions.py     ← sends fake traffic for testing
```

---

## Getting Started

```bash
# bring everything up
docker compose up -d

# the first start takes a few minutes (images and Spark packages), then check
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

After pulling changes, start it with `docker compose up -d --build` so the API image gets the current requirements.

### Tests

They need Python 3.11 and Java, but no running containers.

```bash
pip install -r requirements-dev.txt
pytest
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
  "score":          10,
  "decision":       "APPROVE",
  "flags":          ["AMOUNT_SPIKE:350>70"],
  "latency_ms":     4.21,
  "timestamp":      "2024-01-15T12:34:56Z"
}
```

### `GET /features/{user_id}`

Returns the features the rules engine would use for that user right now.

### `GET /health`

Checks that the API can reach Kafka and Redis.

---

## Rules Engine

Each triggered rule adds points, and the total decides the outcome.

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

A high-risk country always scores at least 40, so it goes to review even when no other rule fires.

---

## What Spark Computes (System 2)

Spark reads the `transactions` topic and writes one key per user per minute, `bucket:{user_id}:{minute}`, refreshed roughly every 5 seconds. `minute` is the Unix time divided by 60, and keys expire after two hours. Each one holds that minute's spend, transaction count and last country.

The API reads the last hour of buckets and adds them up:

| Field            | Window | What it tracks                    |
|------------------|--------|-----------------------------------|
| `velocity_5min`  | 5 min  | Total spend                       |
| `tx_count`       | 1 hr   | Transaction count                 |
| `avg_amount`     | 1 hr   | Average transaction size          |
| `last_country`   | 1 hr   | Most recent country seen          |

Windows are accurate to the minute: a 5-minute window can include up to 59 extra seconds.
