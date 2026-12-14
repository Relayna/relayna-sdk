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
