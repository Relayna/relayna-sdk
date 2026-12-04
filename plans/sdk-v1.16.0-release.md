# Release Relayna SDK 1.16.0

This ExecPlan follows `PLANS.md`. Its Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective sections track the release.

## Purpose / Big Picture

Publish the Relayna SDK wheel and source distribution so users can install the release with resumable child completion and opt-in Spooltail blocking claims. Provide checksums, an SPDX software bill of materials, and GitHub build provenance.

## Progress

- [x] (2026-12-04 16:33Z) Inspect SDK `main` and review the changes since `sdk-v1.15.0`.
- [x] (2026-12-04 16:34Z) Validate the release metadata, run SDK verification, and prepare the release pull request.
- [ ] Land the release preparation and run the GitHub Actions preview.
- [ ] Push `sdk-v1.16.0` and verify the published artifacts.

## Surprises & Discoveries

The SDK installer already pins Spooltail 0.0.8 on `main`. The release workflow tests the locked SDK, generates checksums and an SPDX document, and attests both Python distributions before publishing.

## Decision Log

- 2026-12-04, Codex. Release SDK `main` beginning at `484aafb`. The release preparation changes the version and documentation.
- 2026-12-04, Codex. Describe Spooltail 0.0.8 as the minimum broker and client for blocking claims. The existing polling mode and immediate one-shot claims continue to work with the earlier broker.

## Outcomes & Retrospective

The local SDK suite passed with 871 tests, 21 skips, and 98.18% line coverage. The wheel and source distribution passed `twine check --strict`, and the docs passed a strict build. A clean Python 3.13 install reported version 1.16.0, exposed the new worker interfaces, and installed Spooltail 0.0.8 through the packaged installer.

## Context and Orientation

`pyproject.toml` and `uv.lock` identify the SDK package version. `CHANGELOG.md` supplies the text selected by `scripts/validate-release-metadata.py` for `sdk-v1.16.0`. `.github/workflows/release.yml` supports a manual preview and publishes when a matching SDK tag is pushed.

## Compatibility Boundary

The previous release is `sdk-v1.15.0`. The SDK adds a completion helper and a keyword-only worker option. Existing one-shot workers continue to use immediate claims. A worker configured with a positive claim wait requires Spooltail 0.0.8 or newer for both the broker and native client.

## Plan of Work

Set the package version to 1.16.0, refresh the lockfile, and write release notes using the feature commits on `main`. Verify the SDK, build the distributions, and check that the wheel installs. Preview the release workflow, land the metadata, and push the SDK tag from the verified merge commit.

## Concrete Steps

Run `uv lock`, `python3 scripts/validate-release-metadata.py sdk-v1.16.0`, `make sync`, `bash .codex/skills/code-change-verification/scripts/run.sh`, and `make coverage`. Build and check the packages with `uv build` and `twine check --strict`. Run the manual release workflow before tagging, and check the published assets and their hashes after the tag workflow completes.

## Validation and Acceptance

GitHub marks `sdk-v1.16.0` as the latest release and offers the wheel, sdist, SPDX file, and `SHA256SUMS`. The downloaded distributions match the checksums. The wheel installs as `relayna==1.16.0` and exposes the new worker interfaces.

## Idempotence and Recovery

Check whether the SDK tag and release already exist before acting. If a workflow fails, inspect the failing job before retrying. Keep the publication tag attached to the verified commit.

## Artifacts and Notes

The release tag is `sdk-v1.16.0`. Record the verification results and link the published release in the handoff.

## Interfaces and Dependencies

The release uses `uv`, the SDK's current build backend, and the existing GitHub Actions release workflow. The optional Spooltail installer downloads the separately released and checksum-pinned 0.0.8 wheel.
