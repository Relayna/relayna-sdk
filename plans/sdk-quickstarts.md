# Run a first task twice on either backend

This living plan follows [PLANS.md](../PLANS.md).

## Purpose / Big Picture

A developer can install one verified Python SDK release, double 21 through a real worker, and repeat the exercise against the same running services. Each invocation should print a fresh task identifier, a completed status and 42.

## Progress

- [x] (2026-12-12 15:57Z) Compare the 1.16.0 examples with the released handler, queue and status contracts.
- [x] (2026-12-12 16:02Z) Add standalone scripts and correct the shared setup and reference examples.
- [x] (2026-12-12 16:04Z) Exercise handlers and failure paths in offline checks, then verify both scripts and the Spooltail snippets with live brokers.

## Surprises & Discoveries

Getting Started still fetches 1.12.0. Two example handlers take a mapping alone, while TaskConsumer passes a task envelope and a context. The README's optional consumer timeout prevents queue declaration on RabbitMQ 4.4.1 classic queues. Spooltail's fixed example ID collides with the previous execution and an immediate HTTP read can precede the worker's first event.

## Decision Log

2026-12-12, Codex. Keep one install procedure in docs/releases.md. Use dedicated demo queues and topics, a new task ID for each execution, bounded waits and existing public APIs. The RabbitMQ status hub copies worker events to Redis. The Spooltail client reads terminal status from the broker. Watch the reference HTTP service’s event stream until terminal status before reading the result. This avoids an early 404 while preserving the HTTP contract.

## Outcomes & Retrospective

The eight focused tests passed. Both scripts produced completed results of 42 on two consecutive runs and two concurrent runs per backend. The one-shot Spooltail snippet succeeded twice and the HTTP walkthrough received the terminal event before reading the status and history. The strict docs build passed. Full SDK verification and coverage run on the integrated stack before pushing.

## Context and Orientation

The Python SDK lives in src/relayna. A topology describes RabbitMQ exchanges, queues and routing keys. The worker receives a TaskEnvelope and a TaskContext and publishes a result. With the optional Spooltail broker one native client handles tasks and status without Redis.

## Compatibility Boundary

The implementation strategy uses sdk-v1.16.0 as the released boundary. Only examples, docs and tests change. Preserve the public imports, SDK defaults, request/response formats, broker configuration capabilities and storage keys.

## Plan of Work

Create examples/quickstart_rabbitmq.py and examples/quickstart_spooltail.py. Align README.md, docs/getting-started.md, docs/releases.md and docs/spooltail.md with the working setup. Add tests/test_quickstarts.py for offline regression coverage.

## Concrete Steps

From the repository root run make sync. Start a local RabbitMQ broker with Redis, or install the native Spooltail client with relayna-install-spooltail and start a 0.0.8 broker with loopback gRPC. Run the corresponding command twice.

    python examples/quickstart_rabbitmq.py
    python examples/quickstart_spooltail.py
    uv run pytest -q tests/test_quickstarts.py
    uv run mkdocs build --strict
    bash .codex/skills/code-change-verification/scripts/run.sh
    make coverage

## Validation and Acceptance

Expect separate task IDs, completed status and a doubled result of 42. The verification script runs make format, make lint, make typecheck and make test. Check coverage against the repository gate and verify the documentation builds without warnings.

## Idempotence and Recovery

Use disposable local services for testing. Retain their state between runs. The scripts bound each run to 15 seconds. Reuse the exact previous event only when retrying a submission whose outcome is unknown.

## Artifacts and Notes

The examples print JSON suitable for live checks. Release metadata and version changes belong to the release branch of the stack.

## Interfaces and Dependencies

Python 3.13 or later, the Relayna SDK and either RabbitMQ with Redis or Spooltail with its native client. Override local endpoints with RABBITMQ_URL, REDIS_URL, SPOOLTAIL_TARGET and SPOOLTAIL_TLS as needed.
