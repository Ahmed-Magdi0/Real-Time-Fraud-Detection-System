import time

from fastapi.testclient import TestClient
from kafka.errors import NoBrokersAvailable

import main

TX = {"user_id": "u1", "amount": 50, "country": "EG", "merchant_id": "m1"}


def test_api_answers_while_kafka_is_down(store, monkeypatch):
    def refuse():
        raise NoBrokersAvailable()

    monkeypatch.setattr(main, "get_kafka_producer", refuse)
    with TestClient(main.app) as client:
        start = time.perf_counter()
        assert client.post("/score", json=TX).status_code == 200
        assert time.perf_counter() - start < 1
        assert client.get("/health").json()["kafka"] == "error"
