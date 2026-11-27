from __future__ import annotations

import os
import subprocess
import sys
from importlib.metadata import requires
from pathlib import Path

import pytest
import yaml
from packaging.requirements import Requirement

REPO_ROOT = Path(__file__).resolve().parents[1]


def run_validator(*args: str, cwd: Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "scripts/validate-release-metadata.py", *args],
        cwd=cwd,
        check=False,
        capture_output=True,
        text=True,
    )


def test_sdk_release_metadata_is_semver() -> None:
    result = run_validator("--component", "sdk")

    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith("release metadata ok: sdk-v")


def test_release_metadata_rejects_mismatched_tag() -> None:
    result = run_validator("sdk-v0.0.0")

    assert result.returncode != 0
    assert "does not match package version" in result.stderr


@pytest.fixture
def release_checkout(tmp_path: Path) -> Path:
    script = tmp_path / "scripts/validate-release-metadata.py"
    script.parent.mkdir()
    script.write_bytes((REPO_ROOT / "scripts/validate-release-metadata.py").read_bytes())
    (tmp_path / "pyproject.toml").write_text('[project]\nversion = "2.4.0"\n')
    (tmp_path / "CHANGELOG.md").write_text(
        "## 2.4.0 - Run\nCombined changes\n\n## SDK 2.4.0 - Run\nSDK changes\n\n## Studio 3.0.1 - Run\nStudio changes\n"
    )
    return tmp_path


def test_sdk_release_tag_selects_notes_and_assets(release_checkout):
    tag = "sdk-v2.4.0"
    output = release_checkout / "metadata"
    changelog = release_checkout / "release-notes.md"
    result = run_validator(tag, "--notes-out", str(changelog), "--github-output", str(output), cwd=release_checkout)
    assert result.returncode == 0, result.stderr
    assert changelog.read_text() == "SDK changes\n"
    assert output.read_text() == "version=2.4.0\n"

    workflow = yaml.load((REPO_ROOT / ".github/workflows/release.yml").read_text(), Loader=yaml.BaseLoader)
    assert workflow["on"]["push"]["tags"] == ["sdk-v*"]
    assert workflow["jobs"]["release"]["needs"] == "prepare"
    assert "github.event_name == 'push'" in workflow["jobs"]["release"]["if"]
    steps = workflow["jobs"]["prepare"]["steps"]
    asset_step = next(step for step in steps if step.get("id") == "assets")
    asset_output = release_checkout / "assets"
    subprocess.run(
        ["bash", "-e", "-c", asset_step["run"]],
        env={**os.environ, "GITHUB_OUTPUT": str(asset_output), "RELEASE_TAG": tag},
        check=True,
    )
    assert asset_output.read_text().splitlines()[1:-1] == [
        "dist/*.tar.gz",
        "dist/*.whl",
        f"relayna-sdk-{tag}.spdx.json",
        "SHA256SUMS",
    ]


def test_sdk_release_rejects_other_tags_and_missing_notes(release_checkout):
    for tag in ("v2.4.0", "studio-v2.4.0", "sdk-v02.4.0"):
        assert "invalid release tag" in run_validator(tag, cwd=release_checkout).stderr
    (release_checkout / "CHANGELOG.md").write_text("## Unreleased\n")
    result = run_validator("sdk-v2.4.0", "--notes-out", "release-notes.md", cwd=release_checkout)
    assert "Unable to find CHANGELOG section" in result.stderr


@pytest.mark.parametrize(
    ("package", "vulnerable", "patched"),
    [
        ("certifi", "2026.2.25", "2026.10.19"),
        ("multidict", "6.7.1", "6.9.1"),
    ],
)
def test_distribution_metadata_requires_patched_dependencies(package: str, vulnerable: str, patched: str) -> None:
    dependencies = {requirement.name: requirement for requirement in map(Requirement, requires("relayna") or [])}
    dependency = dependencies[package]

    assert dependency.marker is None
    assert vulnerable not in dependency.specifier
    assert patched in dependency.specifier
