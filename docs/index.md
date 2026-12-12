---
hide:
  - toc
---

# Relayna SDK

Send background tasks from Python, process them in workers and follow the
results through FastAPI. Try a first task that doubles **21** and returns **42**.

## Choose a backend

<div class="relayna-paths" markdown="1">

-   **RabbitMQ + Redis**

    Use the default backend for routed queues, batches or multi-stage
    workflows. RabbitMQ delivers tasks and Redis stores their status.

    [Run a RabbitMQ task](quickstart-rabbitmq.md)

-   **Spooltail**

    Try individual tasks with one broker for work and status history.
    Spooltail is a single-node preview.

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

## Build a service

[Install a release](releases.md#install-a-release) in your application, then
follow the [RabbitMQ integration guide](getting-started.md) or the
[Spooltail worker guide](spooltail.md). To investigate a task across workers,
explore [execution graphs](execution-graphs.md) and
[Relayna Studio](https://github.com/Relayna/relayna-studio).
