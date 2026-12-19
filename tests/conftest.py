"""Shared fixtures for portable services on disposable backends."""

import os
from uuid import uuid4

import pytest


@pytest.fixture(params=["rabbitmq_redis", "spooltail"])
def live(request, monkeypatch):
    backend = request.param
    keys = ("AMQP_URL", "REDIS_URL") if backend == "rabbitmq_redis" else ("SPOOLTAIL_TARGET", "SPOOLTAIL_WS_URL")
    for key in keys:
        value = os.getenv(f"RELAYNA_TEST_{key}")
        if not value:
            if os.getenv("RELAYNA_TEST_REQUIRE_LIVE") == "1":
                pytest.fail(f"Missing disposable broker endpoint RELAYNA_TEST_{key}")
            pytest.skip(f"Set RELAYNA_TEST_{key} for disposable broker tests")
        name = key if backend == "spooltail" else f"RELAYNA_{key}"
        monkeypatch.delenv(f"{name}_FILE", raising=False)
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("RELAYNA_BACKEND", backend)
    return "qasdk" + uuid4().hex
