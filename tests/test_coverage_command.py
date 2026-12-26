"""Exercise the coverage entry point without starting another pytest run."""

import os
import subprocess
from pathlib import Path

import pytest

MAKEFILE = Path(__file__).resolve().parents[1] / "Makefile"
ENDPOINTS = ("AMQP_URL", "REDIS_URL", "SPOOLTAIL_TARGET", "SPOOLTAIL_WS_URL")


def coverage(tmp_path, *, required, missing):
    env = os.environ | {"RELAYNA_TEST_REQUIRE_LIVE": required}
    for name in ENDPOINTS:
        env[f"RELAYNA_TEST_{name}"] = "" if name == missing else "unused"
    return subprocess.run(
        ["make", "-f", str(MAKEFILE), "coverage", "COVERAGE=echo stub-coverage"],
        cwd=tmp_path,
        env=env,
        text=True,
        capture_output=True,
    )


@pytest.mark.parametrize("missing", ENDPOINTS)
def test_required_live_coverage_stops_before_pytest(tmp_path, missing):
    result = coverage(tmp_path, required="1", missing=missing)
    assert result.returncode != 0
    assert f"RELAYNA_TEST_{missing}" in result.stderr
    assert "stub-coverage" not in result.stdout


@pytest.mark.parametrize(("required", "missing"), [("1", None), ("0", "AMQP_URL")])
def test_coverage_still_runs_all_steps(tmp_path, required, missing):
    result = coverage(tmp_path, required=required, missing=missing)
    assert result.returncode == 0, result.stderr
    for step in ("run -m pytest tests", "report", "xml"):
        assert f"stub-coverage {step}" in result.stdout
