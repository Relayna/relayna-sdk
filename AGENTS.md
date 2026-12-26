# Relayna SDK

This repository ships the Python package `relayna`. Start with the public
import or example the caller uses, then follow it into `src/relayna/`.

## What to preserve

- Keep task and status envelopes in `contracts/`. RabbitMQ routing and
  Redis status delivery are separate from Spooltail leases and replay.
  Test both paths when changing shared behavior.
- Check public imports, FastAPI responses, wire formats and stored data
  against the latest `sdk-v*` release. Preserve existing readers or provide
  a tested migration. Unreleased internals can change directly.
- Reproduce the caller's failure in `tests/`. For worker changes, cover what
  happens if delivery repeats or the handler exits before acknowledging.
  Update the matching guide or example when behavior changes.

## Check your work

Use Python 3.13+ and uv from the repository root. Start with `make sync`
and run a focused test with `uv run --extra dev pytest tests/test_contracts.py`.

- Before a code PR run `make format-check lint typecheck test`,
  `make coverage` and `uv build`. Use `make format` to fix formatting.
- For docs run `uv run --extra dev mkdocs build --strict`.

See [Contributing](CONTRIBUTING.md) for setup. Use the [plan template](PLANS.md)
when a migration or multi-stage change needs a written handoff.

To reproduce a failure, copy its full pytest node ID and run that case
first. See [failure triage](CONTRIBUTING.md#reproduce-a-failure) for a
live example. Keep the full verification steps above before submission.

When several worktrees share a busy host, stagger full verification runs
and use the [checks for a busy host](CONTRIBUTING.md#checks-on-a-busy-host).
Keep the same tests and coverage thresholds.

## Tstack skills

Use these [repository skills](.agents/README.md) when the user explicitly
requests a workflow. Read the matching `.agents/skills/<name>/SKILL.md`
before acting. For example, for `$file-pr` read
[the PR instructions](.agents/skills/file-pr/SKILL.md) and honor a request
for a draft.

- Use `$catch-up` to reassess earlier work, `$modernize` to update an aging
  PR, or `$takeover` to continue someone else's work with credit.
- Use `$file-pr` to open a PR, `$leaving-pr-comments` to format authorized
  comments, and `$babysit-pr` to follow checks and reviews.
- Use `$full-stop` to prepare a PR for human merge. Use `$full-send` only
  when the user explicitly authorizes merging.

When asked to monitor a PR, use the event watcher in `$babysit-pr`.
Let it wake the agent when a check or review changes. Avoid timed sleeps
and repeated status requests while the watcher is active.

Keep this repository's verification and approval requirements in force.
A skill cannot grant permission to publish, close, force-push or merge.
