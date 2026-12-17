"""Broker unavailability, poison deliveries and recovery paths."""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from redis.exceptions import RedisError

from relayna._portable_types import SubscriptionError, TransientError
from relayna._rabbit import RabbitBackend

pytestmark = pytest.mark.asyncio


async def test_disconnect_is_retryable_and_credentials_are_private():
    client = RabbitBackend("test", "amqp://broker", "redis://storage")
    client._journal.db.ping = AsyncMock(side_effect=RedisError("private"))
    with pytest.raises(TransientError, match="transport unavailable") as failure:
        async with client:
            pytest.fail("Unavailable journal")
    assert "private" not in str(failure.value)
    client._journal.cursor = AsyncMock(side_effect=RedisError("private"))
    with pytest.raises(SubscriptionError, match="stream unavailable"):
        await anext(client.subscribe("test.status", "t"))


async def test_dispatch_retries_transport_loss(monkeypatch):
    client = RabbitBackend("test", "amqp://broker", "redis://storage")
    client._journal.next_due = AsyncMock(side_effect=[RedisError(), "t"])
    client._send = AsyncMock(side_effect=asyncio.CancelledError)
    delay = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", delay)
    with pytest.raises(asyncio.CancelledError):
        await client._dispatch()
    delay.assert_awaited_once_with(1)
    client._send.assert_awaited_once_with("t")


async def test_invalid_or_duplicate_ticket_is_discarded():
    client = RabbitBackend("test", "amqp://broker", "redis://storage")
    client._consuming = True
    client._journal.change = AsyncMock(side_effect=[None, [1, 0]])
    client._journal.latest = AsyncMock(return_value=None)
    for body in (b"{}", b"bad", b'["t","obsolete"]', b'["t","fresh"]'):
        message = MagicMock(body=body)
        await client._incoming.put(message)
    for _ in range(3):
        assert await client.claim("test.tasks", "workers", lease_ms=500) is None
    with pytest.raises(TransientError, match="Missing task journal"):
        await client.claim("test.tasks", "workers", lease_ms=500)
