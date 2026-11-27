#!/usr/bin/env python3
"""Validate release version metadata across Relayna packages."""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SEMVER = r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
TAG_RE = re.compile(rf"sdk-v(?P<version>{SEMVER})")


def read_project(path: str) -> dict:
    with (REPO_ROOT / path).open("rb") as file:
        return tomllib.load(file)["project"]


def validate_semver(name: str, version: str) -> str:
    if not isinstance(version, str) or not re.fullmatch(SEMVER, version):
        raise ValueError(f"{name} version {version!r} is not strict MAJOR.MINOR.PATCH SemVer")
    return version


def validate_versions() -> str:
    return validate_semver("sdk", read_project("pyproject.toml")["version"])


def write_release_notes(version: str, destination: Path) -> None:
    prefix = "SDK "
    heading = f"## {prefix}{version} -"
    lines: list[str] = []
    capture = False
    for line in (REPO_ROOT / "CHANGELOG.md").read_text().splitlines():
        if line.startswith("## "):
            if capture:
                break
            capture = line.startswith(heading)
        elif capture:
            lines.append(line)
    text = "\n".join(lines).strip()
    if not text:
        raise ValueError(f"Unable to find CHANGELOG section for {prefix}{version}")
    destination.write_text(text + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", nargs="?", help="sdk-vX.Y.Z")
    parser.add_argument("--component", choices=["sdk"])
    parser.add_argument("--notes-out", type=Path)
    parser.add_argument("--github-output", type=Path)
    args = parser.parse_args()

    expected_version = None
    if args.tag is not None:
        tag = TAG_RE.fullmatch(args.tag)
        if tag is None:
            raise ValueError(f"invalid release tag {args.tag!r}; expected sdk-vX.Y.Z")
        expected_version = tag["version"]
    version = validate_versions()
    if expected_version is not None and expected_version != version:
        raise ValueError(f"release tag {args.tag!r} does not match package version {version!r}")

    if args.notes_out:
        write_release_notes(version, args.notes_out)
    if args.github_output:
        with args.github_output.open("a") as output:
            print(f"version={version}", file=output)
    print(f"release metadata ok: sdk-v{version}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (KeyError, OSError, TypeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
