# Contributing

## Local setup

Use Python 3.13 or newer and install the development environment with `uv`:

```bash
uv sync --extra dev
```

## Common commands

Run the test suite:

```bash
uv run --extra dev pytest -q
```

Build the distribution artifacts:

```bash
uv build
```

Build the docs locally:

```bash
uv run --extra dev mkdocs serve
```

## Reproduce a failure

Copy the node ID after `FAILED` in the pytest summary. Keep the parameter
in brackets and quote the ID so the shell passes it through unchanged.
For example, after setting up [disposable services](docs/development.md#verify-portable-services),
rerun the Spooltail cancellation case in the same environment.

```bash
RELAYNA_TEST_REQUIRE_LIVE=1 uv run --no-sync pytest -q -rs \
  'tests/bridge/test_jobs.py::test_defer_preserves_retry_budget_and_pending_cancellation[spooltail]'
```

Check that the case ran and passed. A skip leaves the failure unverified.
For a change shared by both transports, remove `[spooltail]` and repeat with
both backends available. Use `--durations=10` on a longer pytest run to
find slow cases and fixture setup. Run the full checks before opening a PR.

## Checks on a busy host

If several agents share a machine, run focused tests while editing and
take turns running the full suite and coverage. Each full run also builds
the docs in a subprocess. Avoid starting another docs build at the same time.

Follow the [SDK job](.github/workflows/ci.yml) to start disposable RabbitMQ,
Redis and Spooltail services and set the four `RELAYNA_TEST_*` endpoints.
The commands below use the same pinned Spooltail client as that job.
Run them in a subshell to limit concurrency without changing your shell
defaults.

```bash
(
  set -e
  export RAYON_NUM_THREADS=1 UV_CONCURRENT_BUILDS=1 UV_CONCURRENT_INSTALLS=1
  make -j1 sync
  uv run --extra dev pytest tests/test_contracts.py
  make -j1 format-check lint typecheck test
  .venv/bin/relayna-install-spooltail --version 0.1.0
  UV_NO_SYNC=true RELAYNA_TEST_REQUIRE_LIVE=1 make -j1 coverage
  uv build
)
```

This trades elapsed time for lower CPU demand. Leave pytest in its
default single-process mode. `UV_NO_SYNC` keeps the manually installed
client available during coverage.

## Pull requests

- Keep changes focused and update docs when the public behavior changes.
- Preserve the documented submodule imports as the public API surface.
- Add or update tests when behavior or packaging guarantees change.
- Ensure `uv run --extra dev pytest -q` and `uv build` both pass before opening a PR.

## CI runs

Open a pull request to run CI on a feature branch. To check the branch before
opening a PR, select **Actions → CI → Run workflow** and choose the branch.
Pushing another commit to a PR replaces its unfinished CI and docs runs.
Pushes to `main` and tags still run CI independently, and the scheduled
security scan runs daily.
