# 🛡️ Real-Time Fraud Detection System

A dual-path fraud detection pipeline built on **FastAPI**, **Apache Kafka**, **Apache Spark**, and **Redis**.

```
┌─────────────────────────────────────────────────────────────────────────┐
│  System 1 — Scoring Path (5–15 ms)        System 2 — Background         │
│                                                                          │
│  Transaction → FastAPI                    Spark reads Kafka topic        │
│      │                                        │                          │
│      ├─► Write to Kafka (audit log)       Compute rolling windows        │
│      │                                    5-min sum, 1-hr count, etc.    │
│      ├─► Read features from Redis ◄───────────────────────────          │
│      │   (velocity_5min, tx_count,        Write updated features         │
│      │    last_country, avg_amount)        to Redis every ~5 s           │
│      │                                                                   │
│      └─► Rules engine → APPROVE / REVIEW / REJECT                       │
└──────────────────────────────────────────────────────────────────────────┘
```

## Project Layout

```
.
├── docker-compose.yml
├── fastapi/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py              ← System 1 (scoring path)
├── spark-app/
│   ├── job.py               ← System 2 (Spark Structured Streaming)
│   └── requirements.txt
├── notebooks/
│   └── fraud_exploration.ipynb
└── simulate_transactions.py ← load-test / demo script
```

## Quick Start

```bash
# 1. Start all services
docker compose up -d

# 2. Wait ~30 s for Kafka + Spark to be ready, then verify
curl http://localhost:8000/health

# 3. Score a transaction
curl -X POST http://localhost:8000/score \
  -H "Content-Type: application/json" \
  -d '{"user_id":"user_0001","amount":250,"currency":"USD","country":"EG","merchant_id":"merchant_001","card_type":"credit"}'

# 4. Run the simulator (sends 200 transactions at 10/s)
pip install requests
python simulate_transactions.py --rate 10 --count 200
```

## Service URLs

| Service         | URL                          |
|-----------------|------------------------------|
| FastAPI docs    | http://localhost:8000/docs   |
| Kafka UI        | http://localhost:8090        |
| Spark Master UI | http://localhost:8085        |
| Jupyter Lab     | http://localhost:8888        |

## API Reference

### `POST /score`

Request body:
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
Returns the current Redis feature snapshot for a user.

### `GET /health`
Returns health status for the API, Kafka, and Redis.

## Rules Engine

| Rule                  | Points | Trigger                                     |
|-----------------------|--------|---------------------------------------------|
| High-risk country     | +30    | Country in {NG, RU, KP, IR}                |
| Country mismatch      | +20    | Current country ≠ last seen country         |
| Velocity 5-min        | +25    | 5-min rolling spend > $5,000                |
| TX count 1-hour       | +15    | More than 20 transactions in last hour      |
| Amount spike          | +10    | Amount > 5× user's average                 |

**Thresholds**: score ≥ 70 → REJECT · score ≥ 40 → REVIEW · score < 40 → APPROVE

## Spark Features (System 2)

Spark reads the same `transactions` Kafka topic and writes these keys to Redis
every ~5 seconds under `features:{user_id}`:

| Redis Field      | Window  | Description                        |
|------------------|---------|------------------------------------|
| `velocity_5min`  | 5 min   | Sum of transaction amounts         |
| `tx_count`       | 1 hour  | Number of transactions             |
| `avg_amount`     | 1 hour  | Rolling average transaction amount |
| `last_country`   | 1 hour  | Last country seen                  |

All keys expire after **2 hours** (TTL).
