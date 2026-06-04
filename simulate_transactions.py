#!/usr/bin/env python3
"""
simulate_transactions.py
────────────────────────
Fires synthetic transactions at the FastAPI /score endpoint to exercise
both System 1 (scoring) and System 2 (Spark feature computation).

Usage:
    python simulate_transactions.py [--rate 10] [--count 200] [--url http://localhost:8000]

    --rate   : transactions per second  (default: 10)
    --count  : total transactions to send  (default: 200, 0 = infinite)
    --url    : FastAPI base URL
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime

import requests

# Synthetic data pools
USERS     = [f"user_{i:04d}" for i in range(1, 51)]
MERCHANTS = [f"merchant_{i:03d}" for i in range(1, 21)]
COUNTRIES = ["EG", "US", "GB", "DE", "FR", "SA", "AE",
            "NG", "RU", "KP"]

CARD_TYPES = ["credit", "debit", "prepaid"]

# Scenario weights
SCENARIOS = [
    dict(countries=["EG", "US", "GB", "DE", "FR"], amounts=(10, 300), cards=["credit", "debit"], weight=70),
    dict(countries=["EG", "US", "AE", "SA"], amounts=(800, 5000), cards=["credit"], weight=15),
    dict(countries=["NG", "RU", "KP"], amounts=(50, 500), cards=["prepaid"], weight=10),
    dict(countries=["EG"], amounts=(100, 200), cards=["credit"], weight=5),
]

def pick_scenario():
    weights = [s["weight"] for s in SCENARIOS]
    return random.choices(SCENARIOS, weights=weights, k=1)[0]

def make_transaction(force_user: str | None = None) -> dict:
    sc = pick_scenario()
    return {
        "user_id": force_user or random.choice(USERS),
        "amount": round(random.uniform(*sc["amounts"]), 2),
        "currency": "USD",
        "country": random.choice(sc["countries"]),
        "merchant_id": random.choice(MERCHANTS),
        "card_type": random.choice(sc["cards"]),
    }

class Stats:
    def __init__(self):
        self.total = 0
        self.approve = self.review = self.reject = 0
        self.errors = 0
        self.latencies = []

    def record(self, decision: str, latency_ms: float):
        self.total += 1
        self.latencies.append(latency_ms)
        if decision == "APPROVE":
            self.approve += 1
        elif decision == "REVIEW":
            self.review += 1
        else:
            self.reject += 1

    def record_error(self):
        self.total += 1
        self.errors += 1

    def summary(self) -> str:
        if not self.latencies:
            return "No successful requests."
        avg = sum(self.latencies) / len(self.latencies)
        p95 = sorted(self.latencies)[int(len(self.latencies) * 0.95)]
        return (
            f"Sent: {self.total} | "
            f"APPROVE {self.approve} REVIEW {self.review} REJECT {self.reject} ERR {self.errors}\n"
            f"Latency avg={avg:.1f}ms p95={p95:.1f}ms"
        )

def run(base_url: str, rate: float, count: int):
    stats = Stats()
    interval = 1.0 / rate

    print(f"Simulator started -> {base_url}/score")
    print(f"Rate: {rate} tx/s Count: {'infinite' if count == 0 else count}")

    stress_user = random.choice(USERS)

    sent = 0
    while count == 0 or sent < count:
        force = stress_user if (sent % 20) < 5 else None
        tx = make_transaction(force_user=force)

        try:
            t0 = time.perf_counter()
            resp = requests.post(f"{base_url}/score", json=tx, timeout=5)
            rtt = (time.perf_counter() - t0) * 1000

            if resp.status_code == 200:
                data = resp.json()
                decision = data["decision"]
                stats.record(decision, data["latency_ms"])

                flags = ", ".join(data["flags"]) if data["flags"] else "—"
                print(
                    f"[{sent+1:04d}] user={tx['user_id']} amt={tx['amount']:.2f} "
                    f"country={tx['country']} score={data['score']} "
                    f"lat={data['latency_ms']:.1f}ms flags=[{flags}]"
                )
            else:
                stats.record_error()

        except requests.exceptions.ConnectionError:
            stats.record_error()
            print("Connection refused")
        except Exception as exc:
            stats.record_error()
            print(exc)

        sent += 1

        if sent % 25 == 0:
            print("Rolling summary")
            print(stats.summary())

        time.sleep(interval)

    print("Final summary")
    print(stats.summary())

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=10)
    parser.add_argument("--count", type=int, default=200)
    parser.add_argument("--url", type=str, default="http://localhost:8000")
    args = parser.parse_args()

    run(args.url, args.rate, args.count)