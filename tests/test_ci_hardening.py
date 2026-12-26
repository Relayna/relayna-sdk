from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]


def read_workflow(name: str) -> str:
    return (REPO_ROOT / ".github" / "workflows" / name).read_text()


def test_ci_runs_feature_branches_once_and_only_cancels_obsolete_pr_runs() -> None:
    ci = yaml.load(read_workflow("ci.yml"), Loader=yaml.BaseLoader)
    triggers = ci["on"]
    assert triggers["push"] == {"branches": ["main"], "tags": ["**"]}
    assert {"pull_request", "schedule", "workflow_dispatch"} <= triggers.keys()

    for name in ("ci.yml", "docs.yml"):
        workflow = yaml.load(read_workflow(name), Loader=yaml.BaseLoader)
        assert workflow["concurrency"] == {
            "group": "${{ github.workflow }}-${{ github.event.pull_request.number || github.run_id }}",
            "cancel-in-progress": "${{ github.event_name == 'pull_request' }}",
        }


def test_ci_checks_sdk_quality_and_publishes_coverage() -> None:
    ci = read_workflow("ci.yml")

    required_snippets = [
        'python-version: ["3.13", "3.14"]',
        'UV_LOCKED: "true"',
        "run: make format-check\n",
        "run: make lint\n",
        "run: make coverage\n",
        "name: sdk-coverage-py${{ matrix.python-version }}",
        "path: coverage.xml",
    ]

    for snippet in required_snippets:
        assert snippet in ci


def test_ci_verifies_bridge_source_and_installed_wheel() -> None:
    source, wheel = read_workflow("ci.yml").split("  quickstarts:", 1)
    assert "coverage report --include='src/relayna/bridge/*' --no-skip-covered --fail-under=95.01" in source
    assert '"relayna.bridge"' in source
    assert "--extra bridge-mcp --extra bridge-yaml --extra spooltail --no-install-project" in wheel
    assert any("python -I -m pytest" in line and "tests/bridge" in line for line in wheel.splitlines())
    for job in (source, wheel):
        assert 'RELAYNA_TEST_REQUIRE_LIVE: "1"' in job


def test_ci_runs_repository_and_dependency_hardening_checks() -> None:
    ci = read_workflow("ci.yml")

    required_snippets = [
        "name: security hardening",
        "  schedule:\n    - cron:",
        "if: github.event_name != 'schedule'",
        "make security-sdk",
        "aquasecurity/trivy-action@v0.36.0",
        "bandit -r src/relayna --severity-level medium --confidence-level high",
        "gitleaks/releases/download/",
        "semgrep scan --config .semgrep.yml --metrics off --disable-version-check --error",
    ]

    for snippet in required_snippets:
        assert snippet in ci


def test_release_hardens_sdk_artifacts() -> None:
    release = read_workflow("release.yml")

    sdk_snippets = [
        "relayna-sdk-$RELEASE_TAG.spdx.json",
        "subject-path: dist/*",
        "dist/*.tar.gz",
        "dist/*.whl",
    ]

    for snippet in sdk_snippets:
        assert snippet in release
