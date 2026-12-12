# Choose a backend and run a first task

This living ExecPlan follows [PLANS.md](../PLANS.md).

## Purpose / Big Picture

A Python developer opening the SDK (software development kit) docs should be able to choose a task broker, run one example, and recognize a successful result without reading a full service integration guide. The broker accepts work for a worker to process. RabbitMQ pairs with Redis for status storage. Spooltail handles both in one broker.

## Progress

- [x] (2026-12-12 15:57Z) Review the released pages, theme, installation flow and repository policies. Coordinate the example interface with the usability work.
- [x] (2026-12-12 15:58Z) Add the comparison, two guides and navigation.
- [x] (2026-12-12 16:00Z) Improve code, search and link readability and cover the built site with tests.
- [x] (2026-12-12 16:00Z) Verify the strict build and three focused rendering tests.
- [x] (2026-12-12 16:02Z) Run SDK formatting, lint and type checks. The full test attempt hit two WebSocket timeouts on a saturated host.
- [x] (2026-12-12 16:08Z) Verify the integrated branch with 888 tests passing, 21 optional skips, 98.17% line coverage, a strict docs build and package validation.

## Surprises & Discoveries

The shared generated brand tokens intentionally set both code and prose to Manrope. The docs stylesheet can select a local monospace font without modifying the brand exports.

The isolated docs branch builds with informational notices for the release anchor from the preceding usability change. The combined rendering tests now verify the target heading for each link. Two existing Spooltail feedback tests exceeded their 50 ms deadlines during the concurrent verification run on a host with 0% idle CPU.

## Decision Log

2026-12-12, Codex. Following the implementation-strategy skill, keep the URLs and anchors of released reference pages. Use native HTML disclosures and ordinary links so comparison and setup remain usable without JavaScript. Keep the runnable examples and release install commands in the preceding usability change as the single sources of truth.

## Outcomes & Retrospective

The overview compares two backends and links to concise guides with local Docker setup, commands, example JSON and cleanup. All three rendering tests and the strict build passed. The complete suite passed when run serially. Browser checks confirmed the comparison opens and the Spooltail commands fit at 1280 and 390 pixels wide.

## Context and Orientation

The MkDocs Material site renders Markdown in `docs/`. Navigation and Markdown extensions are configured in `mkdocs.yml`. `docs/assets/stylesheets/extra.css` adapts the shared theme. The two runnable examples in `examples/` send 21 and return 42 under a fresh task ID.

## Compatibility Boundary

The baseline is `sdk-v1.16.0`. These are presentation and documentation changes. Public imports, queue names, task formats, stored data and API behavior remain unchanged.

## Plan of Work

Direct readers from `docs/index.md` to `docs/quickstart-rabbitmq.md` or `docs/quickstart-spooltail.md` and keep longer references accessible from the sidebar. Improve the docs CSS and verify the output in `tests/test_docs_onboarding.py`.

## Concrete Steps

Run the following commands from the SDK repository root with Python 3.13 or 3.14 and uv.

    make sync
    uv run mkdocs build --strict
    uv run pytest -q tests/test_docs_onboarding.py
    bash .codex/skills/code-change-verification/scripts/run.sh
    make coverage

The verification script runs `make format`, `make lint`, `make typecheck` and `make test`.

## Validation and Acceptance

The strict build must succeed. The rendered overview must provide both quickstart links with comparison details available in initial HTML. Each guide must point to installation instructions and contain a runnable command and terminal result. Preserve navigation to the existing guides and keep the SDK coverage gate passing.

## Idempotence and Recovery

Rebuild the generated `site/` directory at any time. The new tests build into a temporary directory and require no brokers. A rollback affects only documentation and its tests.

## Artifacts and Notes

Keep verification outcomes in this plan. The integration pass checks desktop and narrow mobile views on the assembled stack.

## Interfaces and Dependencies

Use MkDocs Material and Python Markdown from the existing dev environment. No new runtime or build dependency is needed.
