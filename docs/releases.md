# Relayna SDK releases

Use the **wheel** to add Relayna to an application. To run the repository
examples, use the tagged checkout in the [RabbitMQ](quickstart-rabbitmq.md)
or [Spooltail](quickstart-spooltail.md) guide. You only need one installation
path per environment.

## SDK 1.18.0 source build

[Portable services](portable-services.md) let you choose the worker mode
independently of the transport. Existing applications can keep using the
previous APIs. Check the [discovery flags](portable-api.md) before offering
feedback or restore controls. To wait without holding a lease on Spooltail,
use the matching broker and client from the 0.1.0 source tree. The pinned
installer still targets 0.0.8 for compatibility with existing applications.

## Install a release

Use Python 3.13 or later, an authenticated GitHub CLI with access to
[SDK releases](https://github.com/Relayna/relayna-sdk/releases) and
`shasum`. From an empty directory in Bash or Zsh, create a virtual
environment. These commands use Python 3.14.

```bash
python3.14 -m venv .venv
source .venv/bin/activate
python -V
```

Resolve the latest published tag once, then check both packages against the
release manifest before installing. For the exact version used in the
quickstarts, replace the `tag=$(...)` assignment with `tag=sdk-v1.17.0`,
keeping the trailing `&&`.

```sh
repo=Relayna/relayna-sdk
tag=$(gh release view --repo "$repo" --json tagName --jq .tagName) &&
  gh release download "$tag" --repo "$repo" &&
  shasum -a 256 -c SHA256SUMS &&
  python -m pip install "./relayna-${tag#sdk-v}-py3-none-any.whl"
```

Expect `OK` for the wheel and source distribution. On Linux you can use
`sha256sum --check SHA256SUMS`. If either check fails, stop. Confirm the
repository and tag, then download into a fresh directory. Do not install
a package with a mismatched digest.

```bash
python -c 'import relayna; print("Relayna SDK", relayna.__version__)'
```

The version should match the tag without `sdk-v`. For Spooltail,
[install the native client](spooltail.md#install-and-start-spooltail)
in the same environment. Run `deactivate` when finished.

## Which version does this guide cover?

The captures use [SDK 1.17.0](https://github.com/Relayna/relayna-sdk/releases/tag/sdk-v1.17.0)
at `9cca101`, the latest release and the tip of `main` when tested on
2026-12-13. Both paths use released APIs. The example files and live tests
live in the repository. Changes under **Unreleased** in the
[changelog](https://github.com/Relayna/relayna-sdk/blob/main/CHANGELOG.md)
apply to source checkouts until a release includes them.

| Starting point | What to check |
| --- | --- |
| SDK 1.17.0 | Both examples run against the same package. `RetryPolicy` retains its existing imports. |
| SDK 1.16.0 | Introduced resumable child waits and optional blocking claims. Positive waits require both Spooltail broker and client 0.0.8 or later. The SDK 1.17.0 installer pins client 0.0.8. [Polling and blocking](spooltail.md#wait-for-work-in-a-resident-worker) |
| Before SDK 1.7.0 | Review the [Redis key rollout](redis-topologies.md#version-and-rollout-conditions) before sharing a namespace. The SDK does not migrate old keys. |
| Flat imports or older AMQP messages | See [package imports](migration-v1-to-v2.md) and the [JSON transport migration](json-transport-migration.md). The import guide's “v2” names the module layout used in 1.17.0. |

Spooltail has its own release cycle. [Spooltail 0.0.9](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.0.9)
is newer than the pair used here. For reproducible results, keep the broker
at 0.0.8 with the client installed by SDK 1.17.0. These examples do not
exercise the 0.0.9 dashboard or dead-letter reasons.

Earlier combined SDK and Studio packages remain in the
[release archive](https://github.com/Relayna/relayna/releases).
[Studio](https://github.com/Relayna/relayna-studio) now has its own releases.

## Preview and publish

Maintainers can [preview and publish a release](development.md#preview-and-publish-a-release)
from the SDK repository.
