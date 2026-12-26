# Development

## Environment

This repository uses a `src/` layout and `uv` for development workflows.

From the SDK repository root with Python 3.13+ and uv, install the locked
development environment. Run the commands below from that root.

```bash
uv sync --locked --extra dev
```

## Run tests

```bash
uv run --extra dev pytest -q
```

## Verify portable services

Use disposable RabbitMQ, standalone Redis and Spooltail 0.1.0 with both gRPC and
WebSocket listeners. Set all four variables below to the corresponding
private test endpoints. Use the same checkout as the service under test.
Install the development and worker dependencies together before adding
the pinned native client. Keep that client installed for coverage.

```bash
export RELAYNA_TEST_AMQP_URL="$RABBITMQ_URL"
export RELAYNA_TEST_REDIS_URL="$REDIS_URL"
export RELAYNA_TEST_SPOOLTAIL_TARGET="$SPOOLTAIL_TARGET"
export RELAYNA_TEST_SPOOLTAIL_WS_URL="$SPOOLTAIL_WS_URL"
export RELAYNA_TEST_REQUIRE_LIVE=1
uv sync --locked --extra dev --extra spooltail --extra bridge-mcp
.venv/bin/relayna-install-spooltail --version 0.1.0
.venv/bin/python -I -m pytest -q -rs tests/test_portable.py tests/test_rabbit_portable_live.py tests/bridge
UV_NO_SYNC=1 make coverage
.venv/bin/coverage report --include='src/relayna/bridge/*' --no-skip-covered --fail-under=95.01
```

CI exercises the source and installed wheel. The same handlers test each
mode on both backends, including replay, authorization, redelivery and
cancellation. With `RELAYNA_TEST_REQUIRE_LIVE=1`, `make coverage`
checks that all four endpoint variables are set before starting pytest.
A focused pytest run still needs only the endpoints used by its fixtures.
For offline development, leave this flag unset to skip tests for unavailable
backends. Those skips can leave coverage below the release threshold.

The [Bridge](bridge.md) tests start local HTTP and MCP servers. They kill
a child worker after it receives a report and before it commits the result.
Expect two upstream reads, one completed event and a replay that resumes
after the first attempt's event ID. The suite also delays an old worker's
commit until the replacement finishes. A stale worker must leave the
replacement's result intact. Run both backends without Bridge skips before
shipping. The [job tests](bridge.md#resume-an-external-job) also use
`RELAYNA_TEST_REDIS_URL` on Spooltail. They restore a test checkpoint,
race two updates and kill a worker after the upstream accepted its POST.
The wheel job separately checks that the default 0.0.8 pair rejects job
workers before dispatch. Discard the test stores after the suite.

## Verify both quickstarts

The CI quickstart job runs each example twice against the same disposable
brokers. Each run must complete with a fresh task ID and a doubled value of
`42`. The job also starts the documented FastAPI orders service and its
RabbitMQ worker. It checks for one delivery, one acknowledgment, no retries
and the completed order on the HTTP status route. The regular test suite
skips these network tests.

Start RabbitMQ, Redis and a Spooltail 0.0.8 broker as described in the
[RabbitMQ quickstart](quickstart-rabbitmq.md) and
[Spooltail quickstart](quickstart-spooltail.md). Use disposable services
since the FastAPI example declares and consumes the `orders` queues.
Reuse one checkout. Keep both sets of containers running in the same shell
with `RABBITMQ_URL`, `REDIS_URL`, `SPOOLTAIL_TARGET` and `SPOOLTAIL_TLS` set
as shown in the guides. Stop if any endpoint points outside the disposable
stack. The integration tests use these variables directly.

Run `make sync` after following the guides to restore the development tools.
Install the native client with an authenticated GitHub CLI, then use the
environment's Python directly to keep that client installed.

```bash
make sync
.venv/bin/relayna-install-spooltail
RELAYNA_TEST_QUICKSTARTS=1 .venv/bin/python -I -m pytest -q tests/test_quickstarts_live.py
```

Expect **3 passed**. Run both guides’ cleanup steps when finished.
To check just one backend, add `-k rabbitmq` or `-k spooltail`. The RabbitMQ
case needs only RabbitMQ and Redis and can skip the Spooltail installer.

## Run real-stack smoke checks

These additional scripts use `localhost:5672` and `localhost:6379` directly.
They bypass the quickstart port overrides. Run them only if those ports
serve disposable RabbitMQ and Redis instances.

```bash
PYTHONPATH=src ./.venv/bin/python scripts/real_fastapi_status_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_task_worker_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_workflow_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_sharded_aggregation_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_alias_batch_task_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_queue_args_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_manual_retry_routed_smoke.py
```

The sharded smoke uses deployment-scoped aggregation queue names so repeated
local runs do not collide on the default global shard queue names.

## Build artifacts

```bash
uv build
```

This produces:

- `dist/relayna-<version>.tar.gz`
- `dist/relayna-<version>-py3-none-any.whl`

## Preview and publish a release

A pushed `sdk-vX.Y.Z` tag publishes the `relayna` wheel and source
distribution to GitHub Releases. The workflow tests the locked SDK, checks
both packages, and installs the built wheel in a clean environment. The release
includes package checksums, an SPDX SBOM, and GitHub build provenance.

Set the version in `pyproject.toml`, refresh `uv.lock`, and add a
`## SDK X.Y.Z - YYYY-MM-DD` section in `CHANGELOG.md`.
After merging the release changes, preview that revision on the default branch.

```sh
gh workflow run release.yml -f release_tag=sdk-v1.19.1
```

The preview produces a downloadable workflow artifact. To publish the
verified revision, push its matching `sdk-vX.Y.Z` tag.

See [Install a release](releases.md#install-a-release) for package verification.

## Serve the docs locally

```bash
uv run --locked --extra dev mkdocs build --strict
uv run --locked --extra dev mkdocs serve --dev-addr 127.0.0.1:22354
```

Look for `Documentation built` and a zero exit status. Open `http://127.0.0.1:22354/`
to check the navigation, search and both themes. Use Ctrl+C to stop.
To refresh the terminal captures, use the tagged quickstart commands with
disposable data, a clean prompt and no personal paths. Keep the printed
task ID in the matching JSON block and verify the version in the image.

## Design notes

Contributor-facing implementation plans live here when a feature needs design
alignment before code lands. For the multi-stage workflow design,
see [Workflow topology plan](workflow-topology-plan.md).

## Public API policy

The package root `relayna` is intentionally small and only exposes
`relayna.__version__`.

Import concrete APIs from documented submodules instead of the package root.
