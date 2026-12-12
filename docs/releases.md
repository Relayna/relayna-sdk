# Relayna SDK releases

## Install a release

Use Python 3.13 or later in a virtual environment. In an empty directory, download
the SDK from [GitHub Releases](https://github.com/Relayna/relayna-sdk/releases)
with the GitHub CLI. Verify both packages before installing the wheel.

```sh
gh release download sdk-v1.16.0 --repo Relayna/relayna-sdk
shasum -a 256 -c SHA256SUMS &&
  python -m pip install ./relayna-1.16.0-py3-none-any.whl
```

The checksum command should print `OK` for the wheel and source distribution.
On Linux you can also use `sha256sum --check SHA256SUMS`. To check the installed
version, run `python -m pip show relayna`.

For local development from the SDK checkout, run `uv sync --locked --extra dev`.
Earlier combined releases are available in the
[release archive](https://github.com/sarattha/relayna/releases).

## Preview and publish

A pushed `sdk-vX.Y.Z` tag publishes the `relayna` wheel and source
distribution to GitHub Releases. The workflow tests the locked SDK, checks
both packages, and installs the built wheel in a clean environment. The release
includes package checksums, an SPDX SBOM, and GitHub build provenance.

Set the version in `pyproject.toml`, refresh `uv.lock`, and add a
`## SDK X.Y.Z - YYYY-MM-DD` section in `CHANGELOG.md`.
Run the manual workflow from that revision to preview an SDK release.

```sh
gh workflow run release.yml -f release_tag=sdk-v1.16.0
```

The preview produces a downloadable workflow artifact. To publish the
verified revision, push its matching `sdk-vX.Y.Z` tag.
