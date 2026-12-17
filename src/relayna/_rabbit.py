"""Portable RabbitMQ dispatch with a Redis journal, leases and durable recovery."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import AsyncExitStack, aclosing, asynccontextmanager, suppress
from dataclasses import dataclass
from typing import Any, Self
from uuid import uuid4

import aio_pika
from aio_pika.abc import AbstractIncomingMessage
from aio_pika.exceptions import AMQPError
from redis.exceptions import RedisError

from ._portable_types import Action, StaleLeaseError, SubscriptionError, TransientError
from ._rabbit_store import Journal, Record

logger = logging.getLogger(__name__)
_TRANSPORT = (RedisError, AMQPError, OSError)
_TERMINAL = {"completed", "cancelled", "failed"}


@asynccontextmanager
async def _transport() -> AsyncIterator[None]:
    try:
        yield
    except _TRANSPORT:
        raise TransientError("Service transport unavailable") from None


@dataclass(slots=True)
class RabbitLease:
    record: Record
    generation: int
    deferrals: int
    token: str
    settled: bool = False

    @property
    def task_id(self) -> str:
        return self.record.event["task_id"]


@dataclass(frozen=True, slots=True)
class Delivery:
    kind: str
    event_id: str | None
    data: dict[str, Any]


class RabbitBackend:
    def __init__(self, name: str, amqp_url: str, redis_url: str):
        self.name = name
        self._url = amqp_url
        self._journal = Journal(name, redis_url)
        self._resources = AsyncExitStack()
        self._incoming = asyncio.Queue[AbstractIncomingMessage]()
        self._consuming = False

    @_transport()
    async def __aenter__(self) -> Self:
        async with AsyncExitStack() as stack:
            stack.push_async_callback(self._journal.db.aclose)
            await self._journal.db.ping()
            self._connection = await aio_pika.connect_robust(self._url, timeout=10)
            stack.push_async_callback(self._connection.close)
            self._channel = await self._connection.channel(on_return_raises=True)
            await self._channel.set_qos(prefetch_count=1)
            self._queue = await self._channel.declare_queue(f"relayna.portable.{self.name}.tasks", durable=True)
            self._dispatcher = asyncio.create_task(self._dispatch())
            stack.push_async_callback(self._stop_dispatch)
            self._resources = stack.pop_all()
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self._resources.aclose()

    async def _stop_dispatch(self) -> None:
        self._dispatcher.cancel()
        await asyncio.gather(self._dispatcher, return_exceptions=True)

    @_transport()
    async def ping(self) -> None:
        if self._dispatcher.done() or not self._connection.connected.is_set() or self._channel.is_closed:
            raise TransientError("Task dispatcher unavailable")
        await self._journal.db.ping()

    async def _dispatch(self) -> None:
        while True:
            try:
                task = await self._journal.next_due()
                if task:
                    await self._send(task)
            except (*_TRANSPORT, RuntimeError):
                logger.warning("Task dispatch interrupted. Retrying durable outbox.")
                await asyncio.sleep(1)

    async def _send(self, task: str) -> None:
        ticket = await self._journal.change(task, "reserve", uuid4().hex)
        if not ticket:
            return
        message = aio_pika.Message(
            json.dumps([task, ticket]).encode(),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await self._channel.default_exchange.publish(message, routing_key=self._queue.name, mandatory=True, timeout=10)
        await self._journal.change(task, "sent", ticket)

    async def _receive(self, wait_ms: int) -> AbstractIncomingMessage | None:
        if not self._consuming:
            if not wait_ms:
                return await self._queue.get(fail=False)
            await self._queue.consume(self._incoming.put)
            self._consuming = True
        if not self._incoming.empty():
            return self._incoming.get_nowait()
        if wait_ms:
            with suppress(TimeoutError):
                return await asyncio.wait_for(self._incoming.get(), wait_ms / 1000)
        return None

    @_transport()
    async def claim(self, topic: str, group: str, *, lease_ms: int, wait_ms: int = 0) -> RabbitLease | None:
        # Once Redis has recorded the lease, expiry guarantees recovery even on
        # immediate worker loss. A redelivered Rabbit ticket can now be acked.
        message = await self._receive(wait_ms)
        if message is None:
            return None
        async with message.process(requeue=True):
            try:
                ticket = json.loads(message.body)
                if not isinstance(ticket, list) or len(ticket) != 2 or not all(isinstance(v, str) for v in ticket):
                    raise ValueError
                task, token = ticket
            except (ValueError, TypeError):
                logger.warning("Discarding invalid task ticket")
                return None
            claim = await self._journal.change(task, "claim", token, lease_ms)
            if not claim:
                return None
            record = await self._journal.latest(task, "tasks")
            if record is None:
                raise TransientError("Missing task journal")
            return RabbitLease(record, int(claim[0]), int(claim[1]), token)

    @_transport()
    async def settle(self, lease: RabbitLease, action: Action, *, delay_ms: int = 0) -> None:
        await self._journal.change(lease.task_id, action.value, lease.token, delay_ms)
        lease.settled = action != Action.RENEW

    async def abandon(self, lease: RabbitLease) -> None:
        if not lease.settled:
            with suppress(StaleLeaseError, TransientError):
                await self.settle(lease, Action.RETRY)

    @_transport()
    async def publish(self, topic: str, event: dict[str, Any], *, lease: RabbitLease | None = None) -> int:
        kind = self._kind(topic)
        if kind == "status" and lease is not None:
            return await self._journal.change(lease.task_id, "progress", lease.token, kind=kind, event=event)
        if kind not in {"tasks", "cancel"}:
            raise ValueError("Expected a task, cancellation or leased status")
        op = "submit" if kind == "tasks" else "control"
        return await self._journal.change(event["task_id"], op, kind=kind, event=event)

    @_transport()
    async def complete(
        self, lease: RabbitLease, status_topic: str, event: dict[str, Any], *, finalization_id: str | None = None
    ) -> int:
        offset = await self._journal.change(
            lease.task_id, "complete", lease.token, kind="status", event=event, seal=finalization_id or ""
        )
        lease.settled = True
        return offset

    def _kind(self, topic: str) -> str:
        name, _, kind = topic.rpartition(".")
        if name != self.name or kind not in {"tasks", "cancel", "feedback", "status"}:
            raise ValueError("Unknown service topic")
        return kind

    @_transport()
    async def latest(self, topic: str, task_id: str) -> Record | None:
        return await self._journal.latest(task_id, self._kind(topic))

    @_transport()
    async def history(self, topic: str, task_id: str, *, after: str | None = None) -> list[Record]:
        return await self._journal.history(task_id, self._kind(topic), after)

    async def subscribe(self, topic: str, task_id: str, *, after: str | None = None) -> AsyncGenerator[Delivery]:
        kind = self._kind(topic)
        try:
            start = await self._journal.cursor(task_id, kind, after)
            yield Delivery("ready", None, {})
            if after is not None and kind == "status":
                last = await self._journal.latest(task_id, kind)
                if last and last.event["event_id"] == after and last.event["status"] in _TERMINAL:
                    return
            async with aclosing(self._journal.follow(task_id, kind, start)) as rows:
                async for row in rows:
                    yield Delivery("status", row.event["event_id"], row.event)
                    if kind == "status" and row.event.get("status") in _TERMINAL:
                        return
        except _TRANSPORT:
            raise SubscriptionError("Task event stream unavailable") from None

    @_transport()
    async def send_feedback(self, task_id: str, payload: dict[str, Any], *, feedback_id: str) -> int:
        event = {"task_id": task_id, "event_id": feedback_id, "payload": payload}
        return await self._journal.change(task_id, "control", kind="feedback", event=event)

    @_transport()
    async def seal_feedback(
        self, lease: RabbitLease, status_topic: str, feedback_topic: str, *, after: str | None = None
    ) -> str:
        return await self._journal.change(lease.task_id, "seal", lease.token, cursor=after or "", seal=uuid4().hex)
