"""Connection settings shared by HTTP and Streamable HTTP workers."""

import re
from collections.abc import Callable, Mapping

import httpx

type HeaderProvider = Callable[[], Mapping[str, str]]


def endpoint(value: str) -> httpx.URL:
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


def load_headers(provider: HeaderProvider | None) -> httpx.Headers:
    try:
        headers = httpx.Headers(provider() if provider is not None else {})
        for key, value in headers.multi_items():
            if key != "authorization" and not re.fullmatch(r"x-[a-z0-9_-]+", key):
                raise ValueError
            if not value.isascii() or not value.isprintable() or value.strip() != value or not value:
                raise ValueError
    except Exception:
        raise ValueError("Cannot load worker Authorization or X- headers") from None
    return headers
