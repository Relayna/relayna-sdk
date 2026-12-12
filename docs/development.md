# Development

## Environment

This repository uses a `src/` layout and `uv` for development workflows.

Install the development environment:

```bash
uv sync --extra dev
```

## Run tests

```bash
uv run --extra dev pytest -q
```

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
The scripts accept `RABBITMQ_URL`, `REDIS_URL` and `SPOOLTAIL_TARGET` to
override the default loopback endpoints.

Run `make sync` after following the guides to restore the development tools.
Install the native client with an authenticated GitHub CLI, then use the
environment's Python directly to keep that client installed.

```bash
make sync
.venv/bin/relayna-install-spooltail
RELAYNA_TEST_QUICKSTARTS=1 .venv/bin/python -I -m pytest -q tests/test_quickstarts_live.py
```

To check just one backend, add `-k rabbitmq` or `-k spooltail`. The RabbitMQ
case needs only RabbitMQ and Redis and can skip the Spooltail installer.

## Run real-stack smoke checks

If you have RabbitMQ on `localhost:5672` and Redis on `localhost:6379`, run:

```bash
PYTHONPATH=src ./.venv/bin/python scripts/real_fastapi_status_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_task_worker_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_workflow_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_sharded_aggregation_smoke.py
PYTHONPATH=src ./.venv/bin/python scripts/real_alias_batch_task_smoke.py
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

## Serve the docs locally

```bash
uv run --extra dev mkdocs serve
```

## Design notes

Contributor-facing implementation plans live here when a feature needs design
alignment before code lands. For the proposed multi-stage workflow topology,
see [Workflow topology plan](workflow-topology-plan.md).

## Public API policy

The package root `relayna` is intentionally small and only exposes
`relayna.__version__`.

Import concrete APIs from documented submodules instead of the package root.
