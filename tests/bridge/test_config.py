"""Import only a closed, locally allowlisted operation."""

import json

import httpx
import pytest
import yaml
from fastapi import FastAPI

from relayna.bridge import HTTPBridge
from relayna.bridge.config import http_from_yaml

SCHEMA = {
    "type": "object",
    "properties": {"month": {"type": "string"}, "year": {"type": "integer", "minimum": 2000}},
    "required": ["year"],
    "additionalProperties": False,
}
URL = "https://reports.example/monthly"
PINS = {"operation_id": "report", "method": "POST", "url": URL, "backend": "spooltail", "side_effects": "read_only"}
NATIVE = {"operationId": "report", "method": "POST", "url": URL, "inputSchema": SCHEMA}
PARAM = {"name": "year", "in": "query", "required": True, "schema": SCHEMA["properties"]["year"]}


def api(method="POST", **patch):
    op = {
        "operationId": "report",
        "responses": {"200": {"description": "Report", "content": {"text/plain": {"schema": {"type": "string"}}}}},
    }
    if method == "GET":
        op["parameters"] = [{"name": "month", "in": "query", "required": False, "schema": {"type": "string"}}, PARAM]
    else:
        op["requestBody"] = {"required": True, "content": {"application/json": {"schema": SCHEMA}}}
    return {
        "openapi": "3.1.1",
        "info": {"title": "Reports", "version": "1.0"},
        "servers": [{"url": "https://reports.example"}],
        "paths": {"/monthly": {method.lower(): op | patch}},
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_discovery_equal(method):
    compiled = HTTPBridge(
        name="report",
        url=URL,
        method=method,
        backend="spooltail",
        side_effects="read_only",
        descriptor={"version": "1.0", "title": "report", "input_schema": SCHEMA, "actions": []},
    )
    profiles = []
    for bridge in [compiled] + [
        http_from_yaml(source, **(PINS | {"method": method}))
        for source in [
            yaml.safe_dump(NATIVE | {"method": method}),
            json.dumps(api(method)),
            yaml.safe_dump(api(method)),
        ]
    ]:
        app = FastAPI()
        app.include_router(bridge.service.router())
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://demo") as client:
            profiles.append((await client.get("/relayna/capabilities")).json())
        assert bridge._method == method and str(bridge._url) == URL
    assert profiles == [profiles[0]] * 4


@pytest.mark.parametrize(
    "document",
    [
        NATIVE | {"url": "https://another.example/monthly"},
        NATIVE | {"method": "GET"},
        NATIVE | {"operationId": "other"},
        NATIVE | {"headers": {"Authorization": "private"}},
        NATIVE | {"inputSchema": SCHEMA | {"additionalProperties": True}},
        NATIVE | {"inputSchema": SCHEMA | {"properties": []}},
        NATIVE | {"inputSchema": SCHEMA | {"properties": {"token": {"type": "string"}}}},
        *[
            NATIVE | {"inputSchema": SCHEMA | {"properties": {"year": prop}}}
            for prop in [
                {"type": "string", "default": "private"},
                {"$ref": "https://other.example/"},
                {"type": "array"},
            ]
        ],
        api() | {"openapi": "2.0"},
        api() | {"servers": [{"url": "https://other.example"}]},
        api() | {"security": [{"apiKey": []}]},
        api(operationId="other"),
        api(responses={"200": {"description": "ok", "content": {}}}),
        api(requestBody={"required": False, "content": {"application/json": {"schema": SCHEMA}}}),
    ],
)
def test_reject_document(document):
    with pytest.raises(ValueError, match="^Unsupported or unapproved Bridge definition$"):
        http_from_yaml(yaml.safe_dump(document), **PINS)


@pytest.mark.parametrize(
    "parameters", [[PARAM, PARAM], [PARAM | {"in": "header"}], [PARAM | {"required": "false"}], {}]
)
def test_bad_get(parameters):
    with pytest.raises(ValueError):
        http_from_yaml(json.dumps(api("GET", parameters=parameters)), **(PINS | {"method": "GET"}))


@pytest.mark.parametrize(
    "value",
    [
        "a: &key 1\nb: *key",
        "!!str private",
        "a: 1\na: 2",
        "invalid: [",
        "[" * 30,
        "private" * 30000,
        "1: none",
        "---\n---\n",
    ],
)
def test_malformed(value):
    with pytest.raises(ValueError, match="^Unsupported or unapproved Bridge definition$"):
        http_from_yaml(value, **PINS)


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/x",
        "https://key@example.org",
        "https://example.org/?auth=value",
        "http://example.org/",
        "https://reports.example/../monthly",
    ],
)
def test_unsafe_destination(url):
    with pytest.raises(ValueError):
        http_from_yaml(json.dumps(NATIVE | {"url": url}), **(PINS | {"url": url}))
