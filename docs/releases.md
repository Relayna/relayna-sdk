# Relayna SDK releases

## Install a release

Use Python 3.13 or later in a virtual environment. In an empty directory, download
the SDK from [GitHub Releases](https://github.com/Relayna/relayna-sdk/releases)
with an authenticated GitHub CLI. Resolve the latest published tag once,
then verify both packages before installing the wheel. To pin a specific
release, replace `$(gh release view …)` with its tag, such as `sdk-v1.16.0`.

```sh
repo=Relayna/relayna-sdk
tag=$(gh release view --repo "$repo" --json tagName --jq .tagName) &&
  gh release download "$tag" --repo "$repo" &&
  shasum -a 256 -c SHA256SUMS &&
  python -m pip install "./relayna-${tag#sdk-v}-py3-none-any.whl"
```

The checksum command should print `OK` for the wheel and source distribution.
On Linux you can also use `sha256sum --check SHA256SUMS`. To check the installed
version, run `python -m pip show relayna`.

For local development from the SDK checkout, run `uv sync --locked --extra dev`.
Earlier combined releases are available in the
[release archive](https://github.com/sarattha/relayna/releases).

## Preview and publish

Maintainers can [preview and publish a release](development.md#preview-and-publish-a-release)
from the SDK repository.
