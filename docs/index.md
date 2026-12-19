---
hide:
  - toc
---

# Relayna SDK

Publish a Python task, process it in a worker and read its result by ID.
Both quickstarts double **21** and verify **42** on a local broker.
Use Python 3.13+, Git, uv and Docker.

[Install the SDK in an application](releases.md#install-a-release) ·
[Compare versions](releases.md#which-version-does-this-guide-cover)

## Try Relayna Bridge in SDK 1.19.0

Turn an existing API or MCP tool into a task that an agent can follow
across disconnects. [Run the stream recovery example](bridge-quickstart.md)
or [choose a read, job or approval adapter](bridge.md).

## Choose a backend

<div class="relayna-paths" markdown="1">

-   **RabbitMQ + Redis**

    Use the default backend for routed queues, batches or multi-stage
    workflows. RabbitMQ delivers tasks and Redis stores their status.

    [Run a RabbitMQ task](quickstart-rabbitmq.md)

-   **Spooltail**

    Try individual tasks with one broker for work and status history.
    The 0.0.8 preview needs an authenticated GitHub CLI for its client.

    [Run a Spooltail task](quickstart-spooltail.md)

</div>

<details class="relayna-compare" markdown="1">
<summary>Compare routing, recovery and deployment</summary>

- **Routing.** Choose RabbitMQ for priorities, sharding, aggregation or
  workflows. Spooltail workers in the same group compete for individual tasks.
- **Recovery.** RabbitMQ can send exhausted retries to a dead-letter queue for
  inspection and replay. Spooltail workers renew a lease while processing a task.
  Another worker can claim it if the lease expires.
- **Deployment.** RabbitMQ and Redis run as separate services. Spooltail needs
  its own broker and Python client. Its preview lacks replication and failover.

</details>

## Follow a task

[![RabbitMQ delivers work to the worker and sends status through StatusHub to Redis. Spooltail leases work to the worker and records the result on the same broker.](assets/task-paths.svg)](assets/task-paths.svg)

The two scripts print the same JSON fields. With RabbitMQ, check both the
worker and the status bridge if the result is missing. With Spooltail, check
that the producer and worker share a work topic and the reader uses the
worker's status topic.

## Build a service

| Goal | Where to start |
| --- | --- |
| Wrap an existing API or MCP tool | [Bridge walkthrough](bridge-quickstart.md) · [Adapters and agent interfaces](bridge.md) |
| Run one handler on either backend | [Portable services](portable-services.md) · [HTTP API v1](portable-api.md) |
| Connect a worker to FastAPI | [RabbitMQ integration](getting-started.md) · [Spooltail integration](spooltail.md) |
| Verify a real status response | [Orders service test](getting-started.md#end-to-end-service-example) · [Live backend checks](development.md#verify-both-quickstarts) |
| Find a class or route | [Python modules](components.md) · [RabbitMQ routes](getting-started.md#fastapi-route-surface) · [Spooltail HTTP tasks](spooltail.md#submit-tasks-over-http) |
| Investigate slow or failed work | [Runtime controls](runtime-controls.md) · [Execution graphs](execution-graphs.md) · [Studio telemetry](studio-telemetry.md) |

## Connect other Relayna components

[Gateway](https://github.com/Relayna/relayna-gateway/blob/main/docs/relayna-task-services.md)
controls access to a registered Spooltail-backed task service.
[Studio](https://github.com/Relayna/relayna-studio) reads service capabilities
and task history. For the full stack, see the
[component map](https://github.com/Relayna/relayna),
[deployment profiles](https://github.com/Relayna/relayna-deploy) and
[integration examples](https://github.com/Relayna/relayna-examples).
