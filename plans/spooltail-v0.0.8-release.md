# Release Spooltail 0.0.8 and update the Relayna installer

This ExecPlan follows `PLANS.md`. Its Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective sections track the release and SDK installer update.

## Purpose / Big Picture

Operators can install the official Spooltail Python client with `relayna-install-spooltail` and use a released broker for the SDK's opt-in blocking claims. The installer verifies the published wheel's SHA-256 before it installs the wheel into the invoking Python environment.

## Progress

- [x] (2026-12-04 16:27Z) Review the release workflows and prepare version metadata and notes in the Spooltail repository.
- [x] (2026-12-04 16:31Z) Land [Spooltail PR #23](https://github.com/Relayna/relayna-spooltail/pull/23), publish both tags, and verify the GitHub wheel and GHCR image.
- [x] (2026-12-04 16:32Z) Pin the verified wheel, run the installer and SDK checks, and prepare the SDK installer pull request.

## Surprises & Discoveries

Spooltail publishes the Python distributions from a `v` tag and the tested broker image from a separate `broker-v` tag. The broker workflow also builds an image archive and a Helm package for offline use.

## Decision Log

- 2026-12-04, Codex. Publish both tags from the same verified `main` commit and use the GitHub-hosted wheel's digest in the installer.
- 2026-12-04, Codex. Increment the Helm chart from 0.1.1 to 0.1.2 to package the new app version. Preserve the installer's command and SHA-256 validation.

## Outcomes & Retrospective

Both tag workflows passed. The published image reported `spooltail 0.0.8`, and the packaged Helm chart was 0.1.2 with app version 0.0.8. The installer fetched the released wheel into a clean Python 3.13 environment and installed a client with `wait_ms`. All 73 live Spooltail tests passed with that client against the 0.0.8 broker. A 0.0.7 broker accepted immediate claims and rejected blocking claims with `UNIMPLEMENTED`. The SDK verification script, distribution checks and strict docs build passed. SDK coverage was 98.18% with 871 tests passed and 21 skipped.

## Context and Orientation

`src/relayna/spooltail/_install.py` downloads a named GitHub wheel from `Relayna/relayna-spooltail`. `tests/test_spooltail_installer.py` covers download arguments, digest checking and download failures. The Spooltail repository owns `Cargo.toml`, the Python package metadata and lockfiles, `deploy/helm/spooltail/Chart.yaml`, and the tag-triggered release workflows in `.github/workflows/`.

## Compatibility Boundary

The released Relayna SDK boundary is `sdk-v1.15.0`. The installer update changes the selected wheel while preserving its command, target environment, and fail-closed checksum validation. Spooltail 0.0.8 adds blocking claims via a separate RPC. Immediate claims still use the original RPC, including when the new client talks to a 0.0.7 broker.

## Plan of Work

Bump Spooltail's broker, Python client and optional native decoder metadata and the Helm chart. Run the release checks and land the metadata on `main`. Tag that commit with `v0.0.8` and `broker-v0.0.8`. Download the published wheel and compare its SHA-256 to the GitHub release asset digest before updating the SDK installer and docs.

## Concrete Steps

In the Spooltail checkout, run `cargo test --locked --all-features`, build the release binary and Python distributions, and lint the chart. In the Relayna SDK checkout, run `make sync`, the `code-change-verification` script, and `make coverage`. In a disposable environment, run the SDK installer against the actual GitHub release and run the Spooltail tests against a 0.0.8 broker.

## Validation and Acceptance

GitHub Releases contains the 0.0.8 wheel and source distributions. GHCR serves the 0.0.8 broker, and the Helm chart targets the same broker version. The installer downloads the 0.0.8 wheel, verifies the digest, and installs a client with the `wait_ms` option. The SDK's coverage check and live blocking-claim test pass.

## Idempotence and Recovery

Inspect the release tags, workflow runs, and release assets before retrying a step. Point both tags to the verified revision. Preserve any existing tag and inspect its target if it is already present. A failed download or checksum mismatch exits before installation.

## Artifacts and Notes

Both tags resolve to Spooltail commit `3f48775abd2d5f90965a519ade34966813b1f036`. The [Spooltail 0.0.8 release](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.0.8) hosts the wheel. The SHA-256 of the downloaded wheel matched the GitHub digest `6cf781c04615d52bf583a9d2beb4f4f1ee4d6019a2a4b7faecc676ffffadf9ab`. The broker image is `ghcr.io/relayna/relayna-spooltail:0.0.8`.

## Interfaces and Dependencies

The installer uses `gh` for the release download and `uv` for installation. The blocking worker needs a 0.0.8 broker and client. The package entry point remains `relayna-install-spooltail`.
