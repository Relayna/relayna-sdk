# Verify Python onboarding for Relayna SDK 1.17.0

Maintain this living ExecPlan under [PLANS.md](../PLANS.md).

## Purpose / Big Picture

A Python developer should be able to pick a backend, install the release or
its matching source, run a worker and identify the stored result. Show actual
terminal output so readers can compare their run and recognize failure.

## Progress

- [x] (2026-12-13 09:24Z) Checked origin/main, GitHub release assets, examples and rendered-doc test expectations.
- [x] (2026-12-13 09:30Z) Run both backends and capture their terminal output.
- [x] (2026-12-13 09:32Z) Update entry points, installation, quickstarts and reference navigation.
- [x] (2026-12-13 09:34Z) Validated the site, examples, packaging and pre-push checks.

## Surprises & Discoveries

A listening Docker port did not guarantee a ready RabbitMQ broker. Wait for
the startup log and Redis PONG. Raw theme templates also appeared in the
site output, so exclude the overrides directory from copied pages.

The Material site already has search, copy controls and theme switching.
Tests execute snippets from the README and integration guide and parse
both rendered quickstarts. The SDK installer pins Spooltail 0.0.8.

## Decision Log

On 2026-12-13 Codex chose the tagged examples and dedicated loopback broker
ports so users can repeat the captures without relying on shared data.
Keep tested headings and move detailed README material into the site.

## Outcomes & Retrospective

Both tagged examples and the installed wheel returned 42 with both
backends. All three live checks passed. Captures show the tagged scripts in
a Bash terminal on Python 3.14.7, using RabbitMQ 4.4.1, Redis 8.10.2
and the SDK-pinned Spooltail 0.0.8 pair. Stopped all three containers.

The strict site build, internal link and asset checks, rendered desktop
and mobile checks, search and palette switching passed. SDK verification
passed with 890 tests, 24 skips and 98.17% coverage. The distribution
build succeeded. Spooltail 0.0.9 is a separate release outside these runs.

## Context and Orientation

From the repository root, README.md and docs/index.md guide users to
docs/quickstart-rabbitmq.md and docs/quickstart-spooltail.md. The scripts
in examples/ run a producer and a worker in one process. RabbitMQ delivers
work and the status bridge writes results to Redis. Spooltail holds both
work and status. tests/test_quickstarts_live.py exercises these flows.

## Compatibility Boundary

The release sdk-v1.17.0 and the starting main revision both resolve to
9cca101. This is documentation only. Preserve SDK APIs, protocols, storage,
deployment and publishing settings.

## Plan of Work

Verify the release download, run the examples and capture their output.
Document matching commands, failure checks, cleanup and follow-on guides.
Review links, image readability, navigation and the rendered HTML.

## Concrete Steps

From the SDK root, use Python 3.14, uv, Docker and authenticated gh.
Follow both quickstarts, keeping containers running for the live check.
Use their exported local endpoints in the same shell.

    make sync
    .venv/bin/relayna-install-spooltail
    RELAYNA_TEST_QUICKSTARTS=1 .venv/bin/python -I -m pytest -q tests/test_quickstarts_live.py
    uv run --extra dev mkdocs build --strict
    bash .codex/skills/code-change-verification/scripts/run.sh
    make coverage
    uv run --extra dev pytest -q
    uv build
    git diff --check

## Validation and Acceptance

Each example prints a new ID, completed status and doubled value 42.
The live tests must also see a single acknowledged FastAPI order. Verify
internal links, assets and fragments against the generated site. The
verification script runs make format, make lint, make typecheck and make
test. All should pass with coverage at or above the repository gate.

## Idempotence and Recovery

Stop on port conflicts or checksum errors. Only stop containers created by
the current run, using their IDs. Recreate the isolated services to retry.
A sync may remove the native client, so reinstall it before live tests.

## Artifacts and Notes

Keep only screenshots from successful synthetic runs in docs/assets/.
Do not include local paths, service credentials or terminal history.

## Interfaces and Dependencies

Use the locked SDK environment, published native client, RabbitMQ 4, Redis 8
and Spooltail 0.0.8. No changes to dependencies or runtime configuration.
