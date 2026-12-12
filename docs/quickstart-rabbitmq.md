# Run a RabbitMQ task

Send a task to RabbitMQ, double **21** in a Python worker and read the result
from Redis. You need Python 3.13 or later, uv and either Docker or running
RabbitMQ and Redis services.

## 1. Prepare the example

The example ships in the SDK repository. If you already have a checkout,
open its root directory. Otherwise, use Git to fetch the source.

```bash
git clone https://github.com/Relayna/relayna-sdk.git
cd relayna-sdk
```

Install the locked dependencies.

```bash
uv sync --locked
```

## 2. Start RabbitMQ and Redis

If you already have local services, skip the Docker commands. Otherwise run
these disposable containers on the loopback interface.

```bash
docker run -d --rm --name relayna-rabbit \
  -p 127.0.0.1:5672:5672 rabbitmq:4-alpine
docker run -d --rm --name relayna-redis \
  -p 127.0.0.1:6379:6379 redis:8-alpine
docker exec relayna-rabbit rabbitmqctl await_startup
```

The example connects to `amqp://guest:guest@127.0.0.1:5672/` and
`redis://127.0.0.1:6379/0` by default. Set `RABBITMQ_URL` and `REDIS_URL` to use
other development endpoints.

## 3. Run the worker and check the result

```bash
uv run --no-sync python examples/quickstart_rabbitmq.py
```

Look for a completed task with this result. Each run generates a new task ID.

```json
{
  "task_id": "<generated ID>",
  "status": "completed",
  "result": {"doubled": 42}
}
```

If the example times out after 15 seconds, check both service URLs and confirm
RabbitMQ finished starting before running the example again.

To remove the disposable containers and their data when finished, run

```bash
docker stop relayna-rabbit relayna-redis
```

For your own application, [install a release](releases.md#install-a-release)
and follow the [worker setup guide](getting-started.md#worker-setup).
