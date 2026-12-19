<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/brand/banners/relayna-sdk-wide-dark.png" />
  <img src="docs/assets/brand/banners/relayna-sdk-wide-light.png" alt="Relayna SDK — Your logic. Connected execution." width="800" />
</picture>

# Relayna SDK

Publish a task from Python, run an async handler and read the result by
task ID. Relayna can also serve progress, history and live events through
FastAPI. The worker and API can run in separate processes.

[Run your first task](#quickstart) · [Documentation site](https://relayna.github.io/relayna-sdk/) · [Install a release](docs/releases.md) · [Guide index](docs/index.md) · [Changelog](CHANGELOG.md)

## Choose a backend

| Start here | What runs | Choose it for |
| --- | --- | --- |
| [RabbitMQ + Redis](docs/quickstart-rabbitmq.md) (default) | RabbitMQ delivers tasks and status events. `StatusHub` saves status in Redis. | Routed queues, priorities, batches, sharded aggregation or multi-stage workflows |
| [Spooltail](docs/quickstart-spooltail.md) | One broker leases individual tasks to workers and stores results and history. | Single-task workers, resumable waits and optional feedback on a trusted network |

The original quickstart captures use **SDK 1.17.0** and Python 3.14.
The SDK requires Python 3.13 or later. The Spooltail guide pairs the 0.0.8 client and broker, a
single-node preview without replication or failover.
[Compare capabilities](docs/spooltail.md#capability-differences).

## Relayna Bridge in SDK 1.19.1

Give an existing HTTP API or MCP tool a task queue, replayable events
and a result that an agent can retrieve later. Use an adapter for a
[read-only operation](docs/bridge.md#configure-your-own-operation) or
[require approval before a write](docs/bridge.md#authorize-an-external-write).

[Run the Bridge walkthrough](docs/bridge-quickstart.md) · [Browse the examples](examples/) · [Choose an adapter](docs/bridge.md)

Try the configuration importer from this checkout without a broker.

```bash
make sync
.venv/bin/python -I examples/bridge_config.py
```

The example loads the same report operation from YAML and OpenAPI,
then validates `{"month":"2026-11"}` locally. To see a live task, follow
the [stream demo](docs/bridge-quickstart.md#resume-a-stream). The worker
resumes an interrupted feed and the agent reconnects over WebSocket.
You can also [build a portable service](docs/portable-services.md) with
your own handler and the same [HTTP API](docs/portable-api.md).

## Quickstart

Each guide starts disposable services with Docker, runs one Python process
and shows how to clean up. Use Git, uv and a local Docker engine. Spooltail
also requires an authenticated GitHub CLI for its native client.

1. Follow the [RabbitMQ setup](docs/quickstart-rabbitmq.md) or
   [Spooltail setup](docs/quickstart-spooltail.md) through broker startup.
2. From the tagged SDK checkout, run **only the matching command** in the
   same shell, with the guide's loopback endpoints.

**RabbitMQ + Redis**

```bash
uv run --no-sync python examples/quickstart_rabbitmq.py
```

**Spooltail**

```bash
uv run --no-sync python examples/quickstart_spooltail.py
```

The worker doubles 21. Check for a fresh `task_id`, `"status": "completed"`
and `"doubled": 42` within 15 seconds. The scripts read the result back from
the backend. If either times out, check readiness in the matching guide
before retrying. Stop the containers when you're done.

[![RabbitMQ example on SDK 1.17.0 showing a completed task with doubled value 42](docs/assets/quickstarts/rabbitmq.png)](docs/quickstart-rabbitmq.md)

*Local RabbitMQ and Redis run with synthetic input. The guide includes the
version checks and JSON formatting command shown here.*

### Expose RabbitMQ status through FastAPI

For an application, [install the verified wheel](docs/releases.md#install-a-release).
This example wires the API side of a new service. Supply its broker and Redis
URLs in the environment. Run a [worker](docs/getting-started.md#worker-setup)
with the same queue names and routing key to process tasks.

```python
import os

from fastapi import FastAPI

from relayna.api import (
    create_metrics_router,
    create_relayna_lifespan,
    create_status_router,
    get_relayna_runtime,
)
from relayna.topology import SharedTasksSharedStatusTopology

topology = SharedTasksSharedStatusTopology(
    rabbitmq_url=os.getenv("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/"),
    tasks_exchange="orders.tasks.exchange",
    tasks_queue="orders.tasks.queue",
    tasks_routing_key="orders.task.request",
    status_exchange="orders.status.exchange",
    status_queue="orders.status.queue",
)

app = FastAPI(
    lifespan=create_relayna_lifespan(
        topology=topology,
        redis_url=os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
    )
)
runtime = get_relayna_runtime(app)
app.include_router(
    create_status_router(
        sse_stream=runtime.sse_stream,
        history_reader=runtime.history_reader,
        latest_status_store=runtime.store,
    )
)
app.include_router(create_metrics_router(runtime.metrics))
```

The app exposes `GET /status/{task_id}` for the latest result,
`GET /events/{task_id}` for Server-Sent Events, `GET /history` for bounded
stream replay and `GET /metrics` for Prometheus. The disposable quickstart
uses different queues. To verify these components together, run the
[orders service check](docs/getting-started.md#end-to-end-service-example).

## Find the next step

| Goal | Guide |
| --- | --- |
| Choose imports and understand ownership | [Python modules](docs/components.md) · [Legacy import migration](docs/migration-v1-to-v2.md) |
| Route tasks or combine results | [Topologies](docs/getting-started.md#choose-a-topology) · [Batches](docs/getting-started.md#batch-publishing) · [Workflows](docs/workflow-topology-plan.md) |
| Wrap a read-only operation | [HTTP and SSE reconnect demo](docs/bridge.md) · [MCP tools](docs/bridge.md#call-an-existing-mcp-tool) · [Resumable jobs](docs/bridge.md#resume-an-external-job) |
| Authorize an external write | [Approval and recovery guide](docs/bridge.md#authorize-an-external-write) · [Shipment example](examples/bridge_effects.py) |
| Stream through Bridge | [Read upstream SSE](docs/bridge.md#read-an-upstream-sse-feed) · [Subscribe over WebSocket](docs/bridge.md#subscribe-over-websocket) |
| Configure agent tools | [YAML and OpenAPI](docs/bridge.md#import-an-allowlisted-http-read) · [MCP Tasks](docs/bridge.md#serve-a-bridge-tool-through-mcp-tasks) |
| Build a Spooltail service | [Submit over HTTP](docs/spooltail.md#submit-tasks-over-http) · [Wait for work](docs/spooltail.md#wait-for-work-in-a-resident-worker) · [Send feedback](docs/spooltail.md#send-live-feedback) |
| Investigate a failure | [Retry and dead-letter headers](docs/getting-started.md#retry-and-dlq-headers) · [Failed tasks](docs/getting-started.md#failed-task-snapshots) · [Runtime controls](docs/runtime-controls.md) |
| Operate a service | [Redis topologies](docs/redis-topologies.md) · [Observability](docs/observability.md) · [Execution graphs](docs/execution-graphs.md) · [Studio telemetry](docs/studio-telemetry.md) |
| Work on the SDK | [Contributing](CONTRIBUTING.md) · [Live tests and docs build](docs/development.md) · [Releases](https://github.com/Relayna/relayna-sdk/releases) |

## Where the SDK fits

[Gateway](https://github.com/Relayna/relayna-gateway) governs access to
registered services. [Studio](https://github.com/Relayna/relayna-studio)
inspects tasks and supports operator recovery. Both run separately from
the Python package. For a complete local stack, see the
[Relayna component map](https://github.com/Relayna/relayna),
[deployment profiles](https://github.com/Relayna/relayna-deploy) and
[runnable integrations](https://github.com/Relayna/relayna-examples).

## License

`relayna` is released under the MIT license. See [LICENSE](LICENSE).
