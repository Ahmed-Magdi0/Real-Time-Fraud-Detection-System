"""
Sends transactions through the running stack and checks that they come back
from Kafka, Spark and Redis as features. Used by CI after `docker compose up`.
"""

import sys
import time
import uuid

import requests

API = "http://localhost:8000"
USER = f"smoke_{uuid.uuid4().hex[:8]}"


def score(amount, country):
    tx = {"user_id": USER, "amount": amount, "country": country, "merchant_id": "merchant_001"}
    resp = requests.post(f"{API}/score", json=tx, timeout=10)
    resp.raise_for_status()
    return resp.json()


def wait_for(description, check, timeout):
    print(f"waiting for {description}")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            result = check()
            if result:
                return result
        except requests.RequestException:
            pass
        time.sleep(3)
    sys.exit(f"timed out waiting for {description}")


def healthy():
    status = requests.get(f"{API}/health", timeout=5).json()
    return status if set(status.values()) == {"ok"} else None


def features():
    resp = requests.get(f"{API}/features/{USER}", timeout=5)
    found = resp.json()["features"] if resp.status_code == 200 else {}
    return found if found.get("tx_count") == 3 else None


print(wait_for("API, Kafka and Redis", healthy, 180))

for _ in range(3):
    first = score(2000, "EG")
print("before Spark:", first["decision"], first["flags"])

# Spark downloads its Kafka package on the first start
found = wait_for("Spark to update Redis", features, 420)
print("features:", found)
assert found["velocity_5min"] == 6000, found
assert found["avg_amount"] == 2000, found
assert found["last_country"] == "EG", found

last = score(100, "RU")
print("after Spark:", last["decision"], last["score"], last["flags"], f"{last['latency_ms']} ms")
assert last["decision"] == "REJECT", last
