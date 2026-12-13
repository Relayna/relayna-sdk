# Run a RabbitMQ task

Publish `{"number": 21}`, run a Python worker and read **42** back from
Redis. The [example](https://github.com/Relayna/relayna-sdk/blob/sdk-v1.17.0/examples/quickstart_rabbitmq.py)
runs the publisher, worker and status bridge in one process. You don't need
a web server or Studio.

Use a fresh Bash or Zsh shell, Git, uv, Python 3.13+ and a local Docker
engine. Keep this shell open for cleanup. Use only disposable services.
If a command fails or a host port is occupied, **stop** and clean up any
containers you started. Never substitute a shared or production endpoint.

## 1. Prepare the example

From an empty working directory, check out the release and install its
locked dependencies. The detached HEAD message is expected for a tag.
Run the remaining commands from the `relayna-sdk` root.

```bash
git clone --depth 1 --branch sdk-v1.17.0 https://github.com/Relayna/relayna-sdk.git
cd relayna-sdk
uv sync --locked --python 3.14
```

## 2. Start RabbitMQ and Redis

Save the IDs so cleanup only affects these containers. The RabbitMQ
setting limits the local Erlang VM to two schedulers.

```bash
rabbit_id=$(docker run -d --rm -p 127.0.0.1:22351:5672 \
  -e RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS='+S 2:2' rabbitmq:4-alpine)
redis_id=$(docker run -d --rm -p 127.0.0.1:22352:6379 redis:8-alpine)
```

Check both services. Repeat this block until the log shows
`Server startup complete` and Redis returns `PONG`. On a busy machine RabbitMQ
can take over a minute. Docker can bind the port before AMQP is ready.

```bash
docker logs "$rabbit_id" 2>&1 | grep -F 'Server startup complete'
docker exec "$redis_id" redis-cli ping
```

Set the script's endpoints explicitly. The guest login belongs to the
disposable RabbitMQ image.

```bash
export RABBITMQ_URL='amqp://guest:guest@127.0.0.1:22351/'
export REDIS_URL='redis://127.0.0.1:22352/0'
```

## 3. Run the worker and check the result

```bash
.venv/bin/python -V
.venv/bin/python -c 'import relayna; print("Relayna SDK", relayna.__version__)'
uv run --no-sync python examples/quickstart_rabbitmq.py | .venv/bin/python -m json.tool
```

[![Python 3.14.7 and Relayna SDK 1.17.0 running the RabbitMQ worker and printing a completed task with doubled value 42](assets/quickstarts/rabbitmq.png)](assets/quickstarts/rabbitmq.png)

*Local run at `sdk-v1.17.0` with RabbitMQ 4.4.1 and Redis 8.10.2. Select the
capture to enlarge it. The Docker image tags can pick up newer patches.*

```json
{
    "task_id": "ceeaf108a31f415aa01ba6fb1a9a0742",
    "status": "completed",
    "result": {
        "doubled": 42
    }
}
```

Your ID will differ. The worker publishes `completed` to RabbitMQ.
`StatusHub` stores the event in Redis, then the script calls
`RedisStatusStore.get_latest(task_id)`. The result confirms that the
status made it through both services. Run it again to see a new ID.
Demo queues expire after one minute of inactivity and status has a
60-second lifetime.

## 4. Diagnose or clean up

- **Connection closed or refused.** Check `docker logs --tail 30 "$rabbit_id"`
  and repeat the readiness checks. If a container exited, start a fresh
  pair after cleanup.
- **Timeout or missing result.** The script has a 15-second deadline.
  Confirm both endpoint variables still match the published ports. Run
  without the JSON formatter to see the original error. Each retry submits
  a new task.
- **Next check.** To verify the HTTP status route and worker acknowledgment,
  run the [orders service test](getting-started.md#end-to-end-service-example)
  before cleanup.

Stop each container you started. Docker removes its disposable data on exit.

```bash
docker stop "$rabbit_id"
docker stop "$redis_id"
unset rabbit_id redis_id RABBITMQ_URL REDIS_URL
```

For your application, [install a release](releases.md#install-a-release)
and [configure a worker](getting-started.md#worker-setup) with stable
queue names.
