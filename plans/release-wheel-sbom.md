# Generate the release SBOM from the Relayna wheel

This ExecPlan follows `PLANS.md`. Its Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective sections track the workflow fix.

## Purpose / Big Picture

Every SDK release should publish an SPDX document that identifies the Relayna distribution and the version in the wheel. A release preview or tag build should fail when the generated document lacks that package.

## Progress

- [x] (2026-12-04 16:38Z) Trace the root-only SPDX document to the workflow scan of the `dist` directory containing compressed distributions.
- [x] (2026-12-04 16:40Z) Verify wheel extraction, cataloging, and package validation locally.
- [x] (2026-12-04 16:41Z) Run the hosted preview and inspect the uploaded SPDX file.

## Surprises & Discoveries

Syft can report success while producing a document that describes only the scanned directory. A document root named after the source can also carry a version, so the validation needs the Relayna package URL to distinguish the discovered Python package.

## Decision Log

- 2026-12-04, Codex. Extract the built wheel into a temporary directory and pass its absolute path to Syft. The inventory covers the published wheel contents.
- 2026-12-04, Codex. Validate the package version and package URL before archiving the SBOM. Retain the release asset name and the existing checksum and provenance steps.

## Outcomes & Retrospective

The release step generated an SPDX inventory with `pkg:pypi/relayna@1.16.0` from a fresh wheel using Syft. The SDK verification stack passed with 874 tests, 21 skips, and 98.18% line coverage. The [hosted preview](https://github.com/Relayna/relayna-sdk/actions/runs/47378671625) produced the expected package entry, and both downloaded distributions matched the preview's checksums.

## Context and Orientation

`.github/workflows/release.yml` builds the wheel and source distribution, invokes Syft, and attaches the SPDX JSON on tag pushes. `tests/test_release_metadata.py` exercises release workflow commands against temporary inputs. The previous release `sdk-v1.16.0` already has a corrected SPDX file generated from its published wheel.

## Compatibility Boundary

The release workflow retains the existing package filenames, SPDX JSON asset name, manifest, and attestations. The fix changes the content of the SBOM to identify what ships in the wheel.

## Plan of Work

Update the release workflow to unpack its universal wheel, generate SPDX JSON from the unpacked metadata, and verify the release package. Add tests that exercise the workflow with a valid package, a directory-only result, and a version mismatch.

## Concrete Steps

Run `make sync`, `bash .codex/skills/code-change-verification/scripts/run.sh`, and `make coverage`. Build the wheel with `uv build` and run the workflow step locally with Syft. Dispatch `release.yml` for `sdk-v1.16.0` from the fix branch and inspect the uploaded preview artifact.

## Validation and Acceptance

The preview SPDX JSON contains `pkg:pypi/relayna@1.16.0`. Regression tests confirm that missing package metadata and an incorrect package version stop the build. The preview still contains the wheel, source archive, and `SHA256SUMS`.

## Idempotence and Recovery

Each scan extracts into a fresh temporary directory. A failed scan or package check stops before upload. The manual workflow can be repeated against the fix branch without publishing a tagged release.

## Artifacts and Notes

The workflow preview artifact is `sdk-release-files`. Its SPDX document retains the filename `relayna-sdk-$RELEASE_TAG.spdx.json`.

## Interfaces and Dependencies

Use the Python interpreter and Syft available in the release job. The release has one universal wheel named `relayna-<version>-py3-none-any.whl`.
