from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def read_workflow(name: str) -> str:
    return (REPO_ROOT / ".github" / "workflows" / name).read_text()


def test_ci_runs_repository_and_dependency_hardening_checks() -> None:
    ci = read_workflow("ci.yml")

    required_snippets = [
        "name: security hardening",
        "make security-sdk",
        "aquasecurity/trivy-action@v0.36.0",
        "gitleaks/releases/download/",
        "semgrep/semgrep-action@v1",
        "config: .semgrep.yml",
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
