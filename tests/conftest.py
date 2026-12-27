import sys
from pathlib import Path

import fakeredis
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path += [str(ROOT / "fastapi"), str(ROOT / "spark-app")]


@pytest.fixture
def store(monkeypatch):
    """One fake Redis shared by the Spark writer and the API."""
    import job
    import main

    client = fakeredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(main, "redis_client", client)
    monkeypatch.setattr(job.redis, "Redis", lambda **_: client)
    return client
