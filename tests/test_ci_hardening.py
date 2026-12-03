from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def read_workflow(name: str) -> str:
    return (REPO_ROOT / ".github" / "workflows" / name).read_text()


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
