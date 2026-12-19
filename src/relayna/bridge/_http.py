"""One fixed HTTP operation per service, with bounded UTF-8 responses."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from contextlib import aclosing
from types import TracebackType
from typing import Any, Literal, Self

import httpx

from ..consumer import RetryPolicy
from ..contracts import InteractionDescriptor
from ._base import BridgeFailure, ReadBridge


def _endpoint(value: str) -> httpx.URL:
    try:
        url = httpx.URL(value)
    except (httpx.InvalidURL, ValueError):
        raise ValueError("Invalid upstream URL") from None
    local = url.scheme == "http" and url.host in {"127.0.0.1", "::1", "localhost"}
    if (
        not url.host
        or (url.scheme != "https" and not local)
        or url.userinfo
        or url.query
        or url.fragment
        or (url.port is not None and not 1 <= url.port <= 65535)
    ):
        raise ValueError("Use a fixed HTTPS URL without credentials, query or fragment (HTTP allowed on loopback)")
    return url


class HTTPBridge(ReadBridge):
    """Run an explicitly read-only GET or POST through a standard RelaynaService.

    Open the bridge in the worker to load credentials and own the connection
    pool. Open its service separately in API and worker processes. A result
    field selects one string from a JSON object. Otherwise expect text/plain.
    """

    def __init__(
        self,
        *,
        name: str,
        descriptor: InteractionDescriptor | dict[str, Any],
        side_effects: Literal["read_only"],
        method: Literal["GET", "POST"],
        url: str,
        result_field: str | None = None,
        headers: Callable[[], Mapping[str, str]] | None = None,
        timeout_seconds: float = 60,
        max_response_bytes: int = 65_536,
        backend: str | None = None,
        cancellation: bool = False,
        retry_policy: RetryPolicy | None = None,
        lease_ms: int = 30_000,
        spooltail_tls: bool = False,
    ):
        self._url = _endpoint(url)
        if method not in ("GET", "POST"):
            raise ValueError("Expected GET or POST")
        if result_field is not None and (not isinstance(result_field, str) or not result_field):
            raise ValueError("Expected a nonempty result field")
        if type(max_response_bytes) is not int or not 1 <= max_response_bytes <= 131_072:
            raise ValueError("max_response_bytes must be between 1 and 131072")
        if headers is not None and not callable(headers):
            raise ValueError("Supply a worker header provider")
        super().__init__(
            name=name,
            descriptor=descriptor,
            side_effects=side_effects,
            backend=backend,
            cancellation=cancellation,
            retry_policy=retry_policy,
            timeout_seconds=timeout_seconds,
            lease_ms=lease_ms,
            spooltail_tls=spooltail_tls,
        )
        self._method = method
        self._field = result_field
        self._limit = max_response_bytes
        self._provider = headers
        self._headers = httpx.Headers()
        self._transport: httpx.AsyncHTTPTransport | None = None

    async def __aenter__(self) -> Self:
        if self._transport is not None:
            raise RuntimeError("Bridge already open")
        try:
            headers = httpx.Headers(self._provider() if self._provider is not None else {})
            for key, value in headers.multi_items():
                if key != "authorization" and not re.fullmatch(r"x-[a-z0-9_-]+", key):
                    raise ValueError
                if not value.isascii() or not value.isprintable() or value.strip() != value or not value:
                    raise ValueError
        except Exception:
            raise ValueError("Cannot load worker Authorization or X- headers") from None
        # The transport has no cookie jar, redirect processing or client URL logging.
        self._transport = httpx.AsyncHTTPTransport(trust_env=False, retries=0, limits=httpx.Limits(max_connections=1))
        self._headers = headers
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        transport, self._transport = self._transport, None
        self._headers.clear()
        if transport is not None:
            await transport.aclose()

    async def _call(self, arguments: dict[str, Any]) -> str:
        if self._transport is None:
            raise BridgeFailure("worker_unavailable")
        headers = self._headers.copy()
        headers["Accept-Encoding"] = "identity"
        headers["Accept"] = "application/json" if self._field else "text/plain"
        try:
            request = httpx.Request(
                self._method,
                self._url,
                params=arguments if self._method == "GET" else None,
                json=arguments if self._method == "POST" else None,
                headers=headers,
                extensions={"timeout": httpx.Timeout(self._timeout, connect=min(10, self._timeout)).as_dict()},
            )
        except (httpx.InvalidURL, ValueError):
            raise BridgeFailure("invalid_input") from None
        try:
            async with aclosing(await self._transport.handle_async_request(request)) as response:
                if response.status_code in (408, 429, 500, 502, 503, 504):
                    raise BridgeFailure("upstream_unavailable", retryable=True)
                if response.status_code != 200:
                    raise BridgeFailure("upstream_rejected")
                return await self._read(response)
        except httpx.TimeoutException:
            raise BridgeFailure("timeout", retryable=True) from None
        except httpx.TransportError:
            raise BridgeFailure("upstream_unavailable", retryable=True) from None
        except (ValueError, RecursionError):
            raise BridgeFailure("invalid_response") from None

    async def _read(self, response: httpx.Response) -> str:
        media = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        expected = "application/json" if self._field else "text/plain"
        if media != expected or response.headers.get("content-encoding", "identity").lower() != "identity":
            raise BridgeFailure("invalid_response")
        body = bytearray()
        async for chunk in response.aiter_bytes():
            if len(body) + len(chunk) > self._limit:
                raise BridgeFailure("response_too_large")
            body.extend(chunk)
        text = body.decode("utf-8")
        if self._field:
            data = json.loads(text)
            text = data.get(self._field) if isinstance(data, dict) else None
        if not isinstance(text, str) or not text:
            raise BridgeFailure("invalid_response")
        # A JSON escape can decode to an unpaired surrogate that cannot be published.
        text.encode("utf-8")
        return text
