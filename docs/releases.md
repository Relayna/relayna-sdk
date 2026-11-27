# Relayna SDK releases

A pushed `sdk-vX.Y.Z` tag publishes the `relayna` wheel and source
distribution to [GitHub Releases](https://github.com/Relayna/relayna-sdk/releases).
The workflow tests the locked SDK, checks both packages, and installs the
built wheel in a clean environment. The release includes package checksums,
an SPDX SBOM, and GitHub build provenance.

## Preview and publish

Set the version in `pyproject.toml`, refresh `uv.lock`, and add a
`## SDK X.Y.Z - YYYY-MM-DD` section in `CHANGELOG.md`.
Run the manual workflow from that revision to preview an SDK release.

```sh
gh workflow run release.yml -f release_tag=sdk-v1.14.0
```

The preview produces a downloadable workflow artifact. To publish the
verified revision, push its matching `sdk-vX.Y.Z` tag. Install a specific
release by downloading its wheel and `SHA256SUMS` from GitHub Releases.

```sh
gh release download sdk-v1.14.0 --repo Relayna/relayna-sdk
shasum -a 256 -c SHA256SUMS
python -m pip install ./relayna-1.14.0-py3-none-any.whl
```

For source installs, use `pip install 'relayna @ git+https://github.com/Relayna/relayna-sdk.git'`.
Earlier combined releases are available in the
[release archive](https://github.com/Relayna/relayna/releases).
