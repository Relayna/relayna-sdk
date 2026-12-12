# Run a Spooltail task

Send **21** to a worker and retrieve **42** from the same broker. You need
Python 3.13 or later, uv, an authenticated GitHub CLI and either Docker or
a running Spooltail broker. This example runs without RabbitMQ or Redis.

## 1. Install the Python client

The example ships in the SDK repository. If you already have a checkout,
open its root directory. Otherwise, use Git to fetch the source.

```bash
git clone https://github.com/Relayna/relayna-sdk.git
cd relayna-sdk
```

Install the locked dependencies and the matching native client.

```bash
uv sync --locked
uv run --no-sync relayna-install-spooltail
```

The installer downloads and verifies the client wheel. Use `--no-sync` on
subsequent runs to keep that client installed. The optional `spooltail` extra
provides WebSockets for live feedback. This example only needs gRPC.

## 2. Start the broker

Run the preview broker in a disposable container. This command publishes the
plaintext gRPC listener only on the host's loopback interface.

```bash
docker run -d --rm --platform linux/amd64 \
  --name relayna-spooltail \
  -p 127.0.0.1:7443:7443 \
  -e SPOOLTAIL_GRPC_LISTEN=0.0.0.0:7443 \
  -e SPOOLTAIL_GRPC_TLS=off \
  ghcr.io/relayna/relayna-spooltail:0.0.8
```

You can also [run a local build](spooltail.md#install-and-start-spooltail).
The example uses `127.0.0.1:7443` by default. For another endpoint, set
`SPOOLTAIL_TARGET` to its host and port. Set `SPOOLTAIL_TLS=on` for TLS.

## 3. Submit a task and check the result

Run the example from the SDK checkout.

```bash
uv run --no-sync python examples/quickstart_spooltail.py
```

Look for a completed task with this result. Each run generates a new task ID.

```json
{
  "task_id": "<generated ID>",
  "status": "completed",
  "result": {"doubled": 42}
}
```

If the example times out after 15 seconds, check the broker's gRPC listener and
TLS settings. The HTTP and WebSocket listener uses a different port.

To remove the disposable container and its data when finished, run

```bash
docker stop relayna-spooltail
```

For your own application, [install a release](releases.md#install-a-release)
and follow the [worker guide](spooltail.md#run-a-worker-and-submit-tasks).
