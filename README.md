# Real-time fraud detection

[![CI](https://github.com/Ahmed-Magdi0/Real-Time-Fraud-Detection-System/actions/workflows/ci.yml/badge.svg)](https://github.com/Ahmed-Magdi0/Real-Time-Fraud-Detection-System/actions/workflows/ci.yml)

An API that scores card transactions as they arrive and answers `APPROVE`, `REVIEW` or `REJECT`. It is built with FastAPI, Kafka, Spark Structured Streaming and Redis, and runs on one machine with Docker Compose.

## How it works

```mermaid
flowchart LR
    client([Transaction]) --> api[FastAPI]
    api --> decision([Decision])
    api -- publish --> kafka[(Kafka)]
    kafka --> spark[Spark]
    spark -- per-minute totals --> redis[(Redis)]
    redis -- recent activity --> api
```

FastAPI publishes each transaction to Kafka, reads the user's recent activity from Redis, and applies the rules. Spark reads the same Kafka topic and updates Redis every 5 seconds.

Spark is never part of the request, so a slow batch doesn't delay a decision. The cost is that features trail live traffic by a few seconds. If Kafka is down, the API keeps scoring and logs each transaction it couldn't publish.

## Quick start

```bash
docker compose up -d --build
curl http://localhost:8000/health
```

The first start takes a few minutes while Docker pulls the images and Spark downloads its Kafka package. Once `/health` shows `ok` for all three services, score a transaction:

```bash
curl -X POST http://localhost:8000/score \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user_0001",
    "amount": 250,
    "currency": "USD",
    "country": "EG",
    "merchant_id": "merchant_001",
    "card_type": "credit"
  }'
```

To send 200 transactions at 10 per second:

```bash
pip install requests
python simulate_transactions.py --rate 10 --count 200
```

| Service         | Address                    |
|-----------------|----------------------------|
| API docs        | http://localhost:8000/docs |
| Kafka UI        | http://localhost:8090      |
| Spark master UI | http://localhost:8085      |
| Jupyter Lab     | http://localhost:8888      |

## Rules

Each rule that fires adds points, and the total decides the outcome.

| Rule              | Points | Fires when                                              |
|-------------------|-------:|---------------------------------------------------------|
| High-risk country |     30 | Country is NG, RU, KP or IR                             |
| Velocity          |     25 | Spend in the last 5 minutes, with this one, tops $5,000 |
| Country mismatch  |     20 | Country differs from the user's last one                |
| Transaction count |     15 | The user already made 20 or more in the last hour       |
| Amount spike      |     10 | Amount is over 5 times the user's hourly average        |

| Score     | Decision  |
|-----------|-----------|
| 70 to 100 | `REJECT`  |
| 40 to 69  | `REVIEW`  |
| 0 to 39   | `APPROVE` |

A high-risk country always scores at least 40, so it goes to review even when no other rule fires.

## API

| Endpoint                  | Returns                                                |
|---------------------------|--------------------------------------------------------|
| `POST /score`             | Score, decision and the rules that fired               |
| `GET /features/{user_id}` | The features the rules would use for that user now     |
| `GET /health`             | Whether the API can reach Kafka and Redis              |

A response from `/score`:

```json
{
  "transaction_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "user_id": "user_0042",
  "score": 10,
  "decision": "APPROVE",
  "flags": ["AMOUNT_SPIKE:350>70"],
  "latency_ms": 4.21,
  "timestamp": "2026-01-15T12:34:56.120482Z"
}
```

## Features

Spark writes one Redis key per user per minute, `bucket:{user_id}:{minute}`, holding that minute's spend, transaction count and last country. The API adds up the buckets it needs when a request comes in:

| Feature         | Window    |
|-----------------|-----------|
| `velocity_5min` | 5 minutes |
| `tx_count`      | 1 hour    |
| `avg_amount`    | 1 hour    |
| `last_country`  | 1 hour    |

Adding them up at request time keeps the windows moving even when a user goes quiet. They are accurate to the minute, so a 5-minute window can include up to 59 extra seconds.

## Tests

The tests need Python 3.11 and Java, but no running containers.

```bash
pip install -r requirements-dev.txt
pytest
```

CI also starts the full stack with Docker Compose and runs `scripts/check_stack.py`. The script sends three $2,000 transactions, waits for Spark to turn them into features, then checks that a fourth from a high-risk country is rejected.

## Repository layout

```
.
├── fastapi/                    scoring API
├── spark-app/                  streaming job
├── notebooks/                  exploration and charts
├── scripts/                    end-to-end check
├── tests/
├── docker-compose.yml
└── simulate_transactions.py    test traffic
```
