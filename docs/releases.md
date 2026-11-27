# Relayna SDK Releases

The standalone repository publishes the `relayna` wheel, source distribution,
SBOM, and build provenance from `sdk-vX.Y.Z` tags. See
[SDK releases](https://github.com/Relayna/relayna-sdk/releases) for artifacts.

Install the SDK from its standalone source checkout. Published wheels from the initial combined release are available in the [original release archive](https://github.com/sarattha/relayna/releases).

```bash
pip install 'relayna @ git+https://github.com/Relayna/relayna-sdk.git'
```

Before tagging, set the version in `pyproject.toml`, refresh `uv.lock`, and
add a `## SDK X.Y.Z - YYYY-MM-DD` section in `CHANGELOG.md`. Check metadata
with `python3 scripts/validate-release-metadata.py sdk-vX.Y.Z`.

See the [combined release archive](https://github.com/sarattha/relayna/releases) for earlier
deployment notes and [Relayna Studio releases](https://github.com/Relayna/relayna-studio/releases)
for the control plane.
