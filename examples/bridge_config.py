"""Check two local definitions of one read-only operation without contacting a broker."""

import json
from pathlib import Path

from relayna.bridge.config import http_from_yaml


def load(filename: str):
    # These pins belong to the operator. A document cannot redirect the worker.
    return http_from_yaml(
        Path(__file__).with_name(filename).read_text(encoding="utf-8"),
        operation_id="report",
        method="POST",
        url="https://reports.example/monthly",
        side_effects="read_only",
        backend="spooltail",
    )


if __name__ == "__main__":
    manifest = load("report.yaml")
    openapi = load("report.openapi.yaml")
    if manifest.service.profile != openapi.service.profile:
        raise ValueError("The two service profiles differ")
    print("report.yaml and report.openapi.yaml describe the same POST")
    payload = {"month": "2026-11"}
    manifest.service.profile.input_schema.validate_input(payload)
    print("Validated input:", json.dumps(payload))
