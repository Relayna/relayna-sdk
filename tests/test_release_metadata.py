from __future__ import annotations

import os
import subprocess
import sys
import tomllib
from importlib.metadata import requires
from pathlib import Path
from zipfile import ZipFile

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


def test_current_release_has_notes_and_matching_preview(tmp_path: Path) -> None:
    project = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())["project"]
    tag = f"sdk-v{project['version']}"
    notes = tmp_path / "notes.md"
    result = run_validator(tag, "--notes-out", str(notes))
    assert result.returncode == 0, result.stderr
    assert notes.read_text().strip()
    guide = (REPO_ROOT / "docs/development.md").read_text()
    assert f"gh workflow run release.yml -f release_tag={tag}" in guide.splitlines()


def test_install_guide_uses_one_published_tag_and_checks_both_packages(tmp_path: Path) -> None:
    guide = (REPO_ROOT / "docs/releases.md").read_text()
    snippet = guide.split("```sh\n", 1)[1].split("\n```", 1)[0]
    # Use a synthetic release to catch hardcoded wheel names and premature installation.
    stubs = """
gh() {
  case "$1 $2" in
    'release view') echo sdk-v2.4.0 ;;
    'release download') test "$3" = sdk-v2.4.0 ;;
    *) return 1 ;;
  esac
}
shasum() { test "$*" = '-a 256 -c SHA256SUMS' && test "$VALID" = yes; }
python() { echo "$*" > install-args; }
"""
    for valid in ("no", "yes"):
        result = subprocess.run(
            ["sh", "-c", stubs + snippet],
            cwd=tmp_path,
            env={**os.environ, "VALID": valid},
            capture_output=True,
            text=True,
        )
        installed = tmp_path / "install-args"
        if valid == "no":
            assert result.returncode != 0
            assert not installed.exists()
        else:
            assert result.returncode == 0, result.stderr
            assert installed.read_text().strip() == "-m pip install ./relayna-2.4.0-py3-none-any.whl"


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
    ("package_version", "with_purl", "expected_success"),
    [("2.4.0", True, True), ("2.4.0", False, False), ("2.3.0", True, False)],
)
def test_release_sbom_scans_unpacked_wheel_and_requires_version(tmp_path, package_version, with_purl, expected_success):
    workflow = yaml.load((REPO_ROOT / ".github/workflows/release.yml").read_text(), Loader=yaml.BaseLoader)
    step = next(step for step in workflow["jobs"]["prepare"]["steps"] if step.get("id") == "sbom")
    dist = tmp_path / "dist"
    dist.mkdir()
    with ZipFile(dist / "relayna-2.4.0-py3-none-any.whl", "w") as wheel:
        wheel.writestr("relayna-2.4.0.dist-info/METADATA", "Name: relayna\nVersion: 2.4.0\n")

    syft = tmp_path / "syft"
    syft.write_text(
        """#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

assert sys.argv[1] == "scan"
source = Path(sys.argv[2].removeprefix("dir:"))
assert source.is_absolute()
assert (source / "relayna-2.4.0.dist-info/METADATA").read_text() == "Name: relayna\\nVersion: 2.4.0\\n"
version = os.environ["SBOM_PACKAGE_VERSION"]
package = {"name": "relayna", "versionInfo": version}
if os.environ["SBOM_PACKAGE_PURL"] == "true":
    package["externalRefs"] = [{"referenceType": "purl", "referenceLocator": f"pkg:pypi/relayna@{version}"}]
output = sys.argv[sys.argv.index("--output") + 1].removeprefix("spdx-json=")
Path(output).write_text(json.dumps({"spdxVersion": "SPDX-2.3", "packages": [package]}))
"""
    )
    syft.chmod(0o755)
    result = subprocess.run(
        ["bash", "-e", "-c", step["run"]],
        cwd=tmp_path,
        env={
            **os.environ,
            "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
            "RELEASE_TAG": "sdk-v2.4.0",
            "SBOM_PACKAGE_VERSION": package_version,
            "SBOM_PACKAGE_PURL": str(with_purl).lower(),
        },
        check=False,
        capture_output=True,
        text=True,
    )

    assert (tmp_path / "relayna-sdk-sdk-v2.4.0.spdx.json").is_file(), result.stderr
    if expected_success:
        assert result.returncode == 0, result.stderr
    else:
        assert result.returncode != 0
        assert "SDK SBOM is missing pkg:pypi/relayna@2.4.0" in result.stderr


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
