# Run both SDK quickstarts against installed wheels

This living ExecPlan follows [PLANS.md](../PLANS.md). Keep Progress, Surprises & Discoveries, Decision Log and Outcomes & Retrospective current.

## Purpose / Big Picture

A developer should be able to run either documented Python example twice against the same services and see two independently completed tasks. Check this on pull requests using the built Relayna wheel. A successful documentation build alone cannot catch a rejected queue argument, the wrong number of handler parameters or a duplicate event ID.

## Progress

- [x] (2026-12-12 15:57Z) Inspect the release boundary, installation path, CI jobs and available broker images.
- [x] (2026-12-12 15:59Z) Add an opt-in test that runs each quickstart in two fresh processes and checks both outputs.
- [x] (2026-12-12 16:10Z) Start the FastAPI orders service against real brokers and check the HTTP result, delivery and retry events.
- [x] (2026-12-12 16:11Z) Run the wheel tests locally against RabbitMQ, Redis and Spooltail and verify the full stack.
- [ ] Prepare the release metadata and open the ordered pull requests.

## Surprises & Discoveries

The published Spooltail 0.0.8 broker image is available for Linux amd64. Its gRPC listener must be enabled explicitly. The native client is an independently released wheel and needs to be installed after dependency synchronization.

The worker and the short-lived publisher shared a connection in the guide. The publisher closes its connection on return. Give the worker its own client and exercise the FastAPI lifespan with the actual documented consumer.

## Decision Log

2026-12-12, Codex. The implementation-strategy review uses sdk-v1.16.0 as the boundary. The developer workflow and example verification are the primary changes. The runtime work below this change preserves imports, default polling, queue declarations and serialized data. No migration applies.

2026-12-12, Codex. Keep external services in one CI job using isolated containers, leaving ordinary unit tests offline. Use the same wheel installer and examples as readers and keep the native-client install separate from the test command. Avoid latency assertions on shared runners.

2026-12-12, Codex. Running ty against the actual RabbitMQ script surfaced a pre-existing mismatch. The released topology protocol and routing strategies take Mapping, but the shared and sharded concrete classes annotate the same inputs as dict. Widen only those annotations to Mapping, preserve all routing implementations, exercise read-only mappings, and check both examples with the native client installed in CI.

## Outcomes & Retrospective

All three live tests passed with the integrated wheel. Each backend completed two independent tasks with the result 42. The FastAPI service returned the published order with one delivery, one acknowledgment and zero retries. Local verification passed with 888 tests, 24 optional skips and 98.17% coverage. The strict documentation and package builds passed.

## Context and Orientation

The SDK is a Python package under `src/relayna/`. The examples publish tasks that double 21 using RabbitMQ for work and Redis for status, or Spooltail for both. The CI workflow already measures coverage on Python 3.13 and 3.14. The quickstart job complements those checks.

## Compatibility Boundary

The latest release tag is `sdk-v1.16.0`. The job provisions only disposable local services. No production URLs, broker state or SDK defaults change.

## Plan of Work

Add a test under `tests/` that runs each example twice, checks the terminal result and compares task IDs. Wire this into `.github/workflows/ci.yml` with service health checks. Document local execution in `docs/development.md`. Prepare the version, lockfile, release notes and validation in a final dependent change.

## Concrete Steps

From the SDK checkout run `make sync`, `bash .codex/skills/code-change-verification/scripts/run.sh`, `make coverage`, `uv run mkdocs build --strict`, `uv build` and `uv run twine check --strict dist/*`. Run the live tests following `docs/development.md`. For release preparation run `python3 scripts/validate-release-metadata.py sdk-v1.17.0 --notes-out /tmp/relayna-release-notes.md`.

## Validation and Acceptance

Both runs of each script must complete within the test timeout, exit successfully and return 42 with different task IDs. Formatting, lint, type analysis and tests must pass with at least 98.01% SDK line coverage. Verify the branch order on GitHub. Publishing the release is outside this effort.

## Idempotence and Recovery

Use fresh task IDs and local throwaway services. Rebuild the wheel into an empty output directory after edits. Stop the temporary containers after validation. Retry failed checks in the owning branch before advancing the stack.

## Artifacts and Notes

Record the final local results here and the scope of each change in its pull request.

## Interfaces and Dependencies

Python, uv, Docker, the public RabbitMQ and Redis images, the matching Spooltail broker and native client, and GitHub's read-only workflow token for the installer.
