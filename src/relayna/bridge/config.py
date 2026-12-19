"""Opt-in, data-only YAML and OpenAPI 3.1 import for one operator-approved HTTP read."""

from __future__ import annotations

import re
from typing import Any, Literal

import yaml
from yaml.events import AliasEvent, CollectionEndEvent, CollectionStartEvent

from ..contracts import InteractionDescriptor
from ._http import HTTPBridge
from ._remote import HeaderProvider, endpoint


def _check_keys(node: yaml.Node) -> None:
    # Safe loading would normally keep only the last value of a duplicate key.
    if isinstance(node, yaml.MappingNode):
        seen: set[str] = set()
        for key, value in node.value:
            if key.tag != "tag:yaml.org,2002:str" or key.value in seen:
                raise ValueError
            seen.add(key.value)
            _check_keys(value)
    elif isinstance(node, yaml.SequenceNode):
        for child in node.value:
            _check_keys(child)


def _load(source: str) -> dict[str, Any]:
    if not isinstance(source, str) or len(source.encode()) > 131072:
        raise ValueError
    depth = 0
    for event in yaml.parse(source, Loader=yaml.SafeLoader):
        if isinstance(event, AliasEvent) or getattr(event, "anchor", None) or getattr(event, "tag", None):
            raise ValueError
        if isinstance(event, CollectionStartEvent):
            depth += 1
            if depth > 16:
                raise ValueError
        if isinstance(event, CollectionEndEvent):
            depth -= 1
    _check_keys(yaml.compose(source, Loader=yaml.SafeLoader))
    return yaml.safe_load(source)


def _keys(value: Any, *fields: str) -> None:
    if not isinstance(value, dict) or value.keys() != set(fields):
        raise ValueError


def _openapi(document: dict[str, Any], name: str, method: str, url: str) -> dict[str, Any]:
    _keys(document, "openapi", "info", "servers", "paths")
    _keys(document["info"], "title", "version")
    if not re.fullmatch(r"3\.1\.\d+", document["openapi"]):
        raise ValueError
    (origin,) = document["servers"]
    _keys(origin, "url")
    (path,) = document["paths"]
    if not re.fullmatch(r"/[A-Za-z0-9/_-]*", path) or origin["url"] + path != url:
        raise ValueError
    item = document["paths"][path]
    _keys(item, method.lower())
    op = item[method.lower()]
    _keys(op, "operationId", "responses", "parameters" if method == "GET" else "requestBody")
    if op["operationId"] != name:
        raise ValueError
    _keys(op["responses"], "200")
    response = op["responses"]["200"]
    _keys(response, "description", "content")
    if response["content"] != {"text/plain": {"schema": {"type": "string"}}}:
        raise ValueError
    if method == "POST":
        body = op["requestBody"]
        _keys(body, "required", "content")
        _keys(body["content"], "application/json")
        media = body["content"]["application/json"]
        _keys(media, "schema")
        if body["required"] is not True:
            raise ValueError
        return media["schema"]
    properties = {}
    required = []
    if not isinstance(op["parameters"], list):
        raise ValueError
    for param in op["parameters"]:
        _keys(param, "in", "name", "required", "schema")
        field = param["name"]
        if param["in"] != "query" or field in properties or type(param["required"]) is not bool:
            raise ValueError
        properties[field] = param["schema"]
        if param["required"]:
            required.append(field)
    return {"type": "object", "properties": properties, "required": required, "additionalProperties": False}


def http_from_yaml(
    source: str,
    *,
    operation_id: str,
    method: Literal["GET", "POST"],
    url: str,
    side_effects: Literal["read_only"],
    headers: HeaderProvider | None = None,
    backend: str | None = None,
    cancellation: bool = False,
    spooltail_tls: bool = False,
) -> HTTPBridge:
    """Pin the service ID, method and destination in trusted application code. Accept YAML or JSON."""
    try:
        document = _load(source)
        target = endpoint(url)
        if target.scheme != "https" or str(target) != url or method not in ("GET", "POST"):
            raise ValueError
        if "openapi" in document:
            schema = _openapi(document, operation_id, method, url)
        else:
            _keys(document, "operationId", "method", "url", "inputSchema")
            if (document["operationId"], document["method"], document["url"]) != (operation_id, method, url):
                raise ValueError
            schema = document["inputSchema"]
        # Only the scalar constraints are imported. No references, default values or credential slots.
        _keys(schema, "type", "properties", "required", "additionalProperties")
        if not isinstance(schema["properties"], dict):
            raise ValueError
        for field, prop in schema["properties"].items():
            if (
                not re.fullmatch(r"[A-Za-z][a-zA-Z0-9_]{0,63}", field)
                or re.search(r"token|password|secret|authorization|credential|api_?key|cookie", field, re.I)
                or not isinstance(prop, dict)
                or prop.keys() - {"type", "minLength", "maxLength", "minimum", "maximum"}
            ):
                raise ValueError
        spec = InteractionDescriptor.model_validate(
            {"version": "1.0", "title": operation_id, "input_schema": schema, "actions": []}
        )
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError, yaml.YAMLError):
        raise ValueError("Unsupported or unapproved Bridge definition") from None
    return HTTPBridge(
        name=operation_id,
        descriptor=spec,
        method=method,
        url=url,
        side_effects=side_effects,
        headers=headers,
        backend=backend,
        cancellation=cancellation,
        spooltail_tls=spooltail_tls,
    )
