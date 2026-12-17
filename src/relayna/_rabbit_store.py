"""Redis journal and fenced outbox transitions for the portable RabbitMQ transport.

Every task transition, including making work eligible, is a single Redis operation.
RabbitMQ carries persistent dispatch tickets. A ticket may be sent twice after a
lost publisher confirmation, but only its first claim can change the task.
"""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any

from redis.asyncio import Redis

from ._portable_types import (
    ConflictError,
    CursorGapError,
    FeedbackPendingError,
    MissingTaskError,
    SealedError,
    StaleLeaseError,
)
from ._redis import redis_key

# A sorted set is both the durable outbox and the recovery timer for leased
# tasks. A bounded list is only a wake-up hint. Losing the hint is harmless.
_CLOCK = """
local call = redis.call
local clock = call('TIME')
local now = tonumber(clock[1])*1000 + math.floor(tonumber(clock[2])/1000)
local due, wake = KEYS[1], KEYS[2]
"""

_NEXT = (
    _CLOCK
    + """
local first = call('ZRANGE', due, 0, 0, 'WITHSCORES')
if #first == 0 then return {'', 30000} end
return {first[1], tonumber(first[2]) - now}
"""
)

_CHANGE = (
    _CLOCK
    + """
local state, stream = KEYS[3], KEYS[4]
local task, op, token, delay = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4])
local kind, id, body, seal = ARGV[5], ARGV[6], ARGV[7], ARGV[8]
local function get(field) return call('HGET', state, field) end
local function put(...) return call('HSET', state, ...) end
local function schedule(wait)
    call('ZADD', due, now + wait, task)
    call('LPUSH', wake, '1')
    call('LTRIM', wake, 0, 0)
end
local phase = get('phase')
local function owns()
    return phase == 'active' and get('owner') == token and tonumber(get('until')) > now
end
local function append()
    local offset = call('HINCRBY', state, kind .. ':count', 1)
    call('XADD', stream, offset .. '-0', 'json', body)
    put(kind .. ':cursor:' .. id, offset, kind .. ':last', id)
    return offset
end
local function duplicate()
    local index = get(kind .. ':cursor:' .. id)
    if not index then return end
    local pos = index .. '-0'
    local row = call('XRANGE', stream, pos, pos)
    if #row == 1 and row[1][2][2] == body then return tonumber(index) end
    return 'conflict'
end
if op == 'reserve' then
    local score = call('ZSCORE', due, task)
    if not score or tonumber(score) > now then return false end
    -- Reuse the dispatch ticket if a publisher timed out before confirming.
    local ticket = phase == 'sending' and get('ticket') or token
    put('phase', 'sending', 'ticket', ticket)
    call('ZADD', due, now + 15000, task)
    return ticket
elseif op == 'sent' then
    if phase == 'sending' and get('ticket') == token then
        put('phase', 'queued')
        call('ZREM', due, task)
    end
    return true
elseif op == 'claim' then
    if (phase ~= 'sending' and phase ~= 'queued') or get('ticket') ~= token then return false end
    put('phase', 'active', 'owner', token, 'until', now + delay, 'changed', '0')
    schedule(delay)
    return {call('HINCRBY', state, 'generation', 2) - 1, get('deferrals') or '0'}
elseif op == 'submit' then
    if phase then return duplicate() or 'conflict' end
    put('phase', 'pending')
    schedule(0)
    return append()
end
if not phase then return 'missing' end
if op == 'control' then
    -- A retried receipt survives sealing and completion.
    if kind == 'feedback' then
        local prior = duplicate()
        if prior then return prior end
    end
    if phase == 'done' or get('sealed') or get('cancel:last') then
        if kind == 'cancel' and phase ~= 'done' then return duplicate() or 'sealed' end
        return 'sealed'
    end
    if phase == 'waiting' or (phase == 'retry' and kind == 'cancel') then schedule(0) end
    if phase == 'active' then put('changed', '1') end
    return append()
end
-- A cancellation accepted between the worker's last read and completion
-- wins even when the caller retries after losing the response.
if op == 'complete' and get('cancel:last') then body = ARGV[9] end
if op == 'complete' and phase == 'done' and get('owner') == token then
    return duplicate() or 'stale'
end
if not owns() then return 'stale' end
if op == 'renew' then
    put('until', now + delay)
    schedule(delay)
elseif op == 'seal' then
    if (get('feedback:last') or '') ~= id then return 'pending' end
    if get('cancel:last') then return 'sealed' end
    if not get('sealed') then put('sealed', seal) end
    return get('sealed')
elseif op == 'progress' then
    return duplicate() or append()
elseif op == 'complete' then
    if seal ~= '' and get('sealed') ~= seal then return 'stale' end
    if duplicate() then return 'conflict' end
    local offset = append()
    put('phase', 'done')
    call('ZREM', due, task)
    return offset
elseif op == 'dead_letter' then
    put('phase', 'done')
    call('ZREM', due, task)
else
    if op == 'defer' then
        call('HINCRBY', state, 'deferrals', 1)
        if get('changed') == '1' then delay = 0 end
        put('phase', 'waiting')
    else
        put('phase', 'retry')
    end
    if get('cancel:last') then delay = 0 end
    schedule(delay)
end
return true
"""
)

_ERRORS = {
    "stale": StaleLeaseError,
    "conflict": ConflictError,
    "sealed": SealedError,
    "missing": MissingTaskError,
    "pending": FeedbackPendingError,
}


@dataclass(frozen=True, slots=True)
class Record:
    offset: int
    event: dict[str, Any]


def _record(row: Any) -> Record:
    return Record(int(row[0].split("-")[0]), json.loads(row[1]["json"]))


class Journal:
    """One durable journal per service. Redis must use persistence and no eviction."""

    def __init__(self, name: str, redis_url: str) -> None:
        self.db = Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=5, socket_timeout=40)
        self.root = redis_key("portable", name, name)
        self.due = self.root + ":due"
        self.wake = self.root + ":wake"
        self._next = self.db.register_script(_NEXT)
        self._change = self.db.register_script(_CHANGE)

    def state(self, task: str) -> str:
        return f"{self.root}:task:{len(task)}:{task}"

    async def next_due(self) -> str:
        task, wait = await self._next(keys=[self.due, self.wake])
        if wait <= 0:
            return task
        await self.db.blpop(self.wake, timeout=min(wait / 1000, 30))
        return ""

    async def change(
        self,
        task: str,
        op: str,
        token: str = "",
        delay: int = 0,
        *,
        kind: str = "",
        event: dict[str, Any] | None = None,
        cursor: str = "",
        seal: str = "",
    ) -> Any:
        state = self.state(task)
        body = ""
        if event is not None:
            if task != event["task_id"]:
                raise ValueError("Task identity mismatch")
            cursor = event["event_id"]
            body = json.dumps(event, sort_keys=True, separators=(",", ":"), allow_nan=False)
        cancelled = body
        if op == "complete" and event and event["status"] != "cancelled":
            # Drop superseded result, message and snapshot metadata.
            identity = {"task_id", "event_id", "timestamp", "service", "correlation_id", "spec_version"}
            safe = {k: v for k, v in event.items() if k in identity}
            cancelled = json.dumps({**safe, "status": "cancelled"}, sort_keys=True, separators=(",", ":"))
        result = await self._change(
            keys=[self.due, self.wake, state, state + ":" + kind],
            args=[task, op, token, delay, kind, cursor, body, seal, cancelled],
        )
        if isinstance(result, str) and result in _ERRORS:
            raise _ERRORS[result](result)
        return result

    async def latest(self, task: str, kind: str) -> Record | None:
        rows = await self.db.xrevrange(self.state(task) + ":" + kind, count=1)
        return _record(rows[0]) if rows else None

    async def cursor(self, task: str, kind: str, after: str | None) -> str:
        if after is None:
            return "0-0"
        state = self.state(task)
        offset = await self.db.hget(state, kind + ":cursor:" + after)
        if offset is None:
            rows = await self.db.xrange(state + ":" + kind, count=1)
            raise CursorGapError(_record(rows[0]).event["event_id"] if rows else None)
        return str(offset) + "-0"

    async def history(self, task: str, kind: str, after: str | None) -> list[Record]:
        start = await self.cursor(task, kind, after)
        rows = await self.db.xrange(self.state(task) + ":" + kind, min="(" + start, count=64)
        return [_record(row) for row in rows or []]

    async def follow(self, task: str, kind: str, start: str) -> AsyncGenerator[Record]:
        key = self.state(task) + ":" + kind
        while True:
            rows = await self.db.xread({key: start}, count=64, block=15000)
            if rows:
                for row in dict(rows)[key]:
                    start = str(row[0])
                    yield _record(row)
