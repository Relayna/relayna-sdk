# Run a Spooltail task

Submit `{"number": 21}` and read **42** back from the broker. The
[example](https://github.com/Relayna/relayna-sdk/blob/sdk-v1.17.0/examples/quickstart_spooltail.py)
runs a producer and a worker in one Python process. Spooltail stores the
task and its status history. This path needs no RabbitMQ or Redis.

Use a fresh Bash or Zsh shell, Git, uv, Python 3.13+, an authenticated
GitHub CLI with release access and a local Docker engine that can run
`linux/amd64` images. Keep the same shell open. Use only a disposable
broker because the example uses fixed work and status topics. Stop on
errors and clean up the container if it started.

## 1. Install the Python client

Start in an empty directory. Run the remaining commands from the cloned
`relayna-sdk` root. If you already have the quickstart checkout at
`sdk-v1.17.0`, skip the clone and enter that directory.

```bash
git clone --depth 1 --branch sdk-v1.17.0 https://github.com/Relayna/relayna-sdk.git
cd relayna-sdk
uv sync --locked --python 3.14
uv run --no-sync relayna-install-spooltail
```

The installer verifies the SHA-256 digest of the **0.0.8** native client.
Stop on a download or digest error. Check access to the
[client release](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.0.8)
before retrying. Keep `--no-sync` on subsequent runs so uv preserves this
separately installed package. The optional `spooltail` extra provides
WebSockets for feedback. This example uses gRPC only.

## 2. Start the broker

The 0.0.8 broker is a single-node preview. This command publishes only
its plaintext gRPC listener on loopback. Stop if Docker reports a port
conflict. For a native build, see [Spooltail setup](spooltail.md#install-and-start-spooltail).

```bash
spool_id=$(docker run -d --rm --platform linux/amd64 \
  -p 127.0.0.1:22353:7443 \
  -e SPOOLTAIL_GRPC_LISTEN=0.0.0.0:7443 \
  -e SPOOLTAIL_GRPC_TLS=off \
  ghcr.io/relayna/relayna-spooltail:0.0.8)
docker logs "$spool_id"
```

Wait for `gRPC listening on http://0.0.0.0:7443` in the container log.
Repeat only `docker logs "$spool_id"` if needed. Point the host client at
the mapped port and override any inherited TLS setting for this local run.

```bash
export SPOOLTAIL_TARGET=127.0.0.1:22353
export SPOOLTAIL_TLS=off
```

## 3. Submit a task and check the result

```bash
.venv/bin/python -V
.venv/bin/python -c 'import relayna; print("Relayna SDK", relayna.__version__)'
uv run --no-sync python examples/quickstart_spooltail.py | .venv/bin/python -m json.tool
```

[![Python 3.14.7 and Relayna SDK 1.17.0 running the Spooltail worker and printing a completed task with doubled value 42](assets/quickstarts/spooltail.png)](assets/quickstarts/spooltail.png)

*Local run at `sdk-v1.17.0` with Spooltail broker and client 0.0.8.
Select the capture to enlarge it.*

```json
{
    "task_id": "919d6dd10e244460af6102104c01cc18",
    "status": "completed",
    "result": {
        "doubled": 42
    }
}
```

Each run creates a new task ID. The worker claims a lease, which gives it
time to process the task. When the handler returns, the broker commits
the terminal result with the acknowledgment. `wait_for_spooltail_task`
reads that result from the status topic. Look for both `completed` and
`doubled` equal to 42.

## 4. Diagnose or clean up

- **Missing `relayna_spooltail`.** Run the installer again after any
  environment sync. Confirm you are using this checkout's `.venv`.
- **gRPC error or 15-second timeout.** Check the log and mapped port.
  The HTTP/WebSocket listener on 7474 cannot accept gRPC calls. Confirm
  `SPOOLTAIL_TLS=off` for this local container. Run without the JSON
  formatter to see the original error. Retrying creates a new task.

Stop only the container created above. Its journal is disposable.

```bash
docker stop "$spool_id"
unset spool_id SPOOLTAIL_TARGET SPOOLTAIL_TLS
```

For your application, [install a release](releases.md#install-a-release),
[configure a worker](spooltail.md#run-a-worker-and-submit-tasks) and
[choose distinct topics](spooltail.md#use-spooltail-as-infrastructure).
