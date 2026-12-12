# Keep retry-enabled Spooltail workers lightweight

This living ExecPlan follows [PLANS.md](../PLANS.md).

## Purpose / Big Picture

A Spooltail worker should be able to configure retries without loading the
RabbitMQ client or FastAPI. Importing a RabbitMQ worker later in the same
process should still return the original class.

## Progress

- [x] (2026-12-12 15:56Z) Inspect the released package and reproduce the import chain.
- [x] (2026-12-12 15:58Z) Exercise retry-enabled startup and legacy imports in tests.
- [x] (2026-12-12 16:03Z) Isolate retry configuration, measure both startup paths, and verify the SDK.

## Surprises & Discoveries

The existing fresh-process test covers the worker alone. The example also
imports `RetryPolicy` from `relayna.consumer`. Both the package initializer and
the module defining that dataclass import RabbitMQ dependencies.

## Decision Log

2026-12-12, Codex. Follow the implementation-strategy skill. Load broker
exports on demand, with explicit imports for static type checkers, as in
`relayna.spooltail`. Give the policy a lightweight public home and keep its
existing aliases. Check module membership instead of enforcing elapsed times
on shared runners.

2026-12-12, Codex. Define the policy at the public package path already
available in the previous release. The context module re-exports it. Both
versions can deserialize policies from either path.

## Outcomes & Retrospective

The fresh-process test failed on the initial checkout because FastAPI,
aio-pika and both worker modules were loaded. After the change, 157 focused
tests passed and six optional broker tests skipped. A local two-way pickle
check with the 1.16.0 source tree succeeded. The SDK verification script passed. Coverage
reported 877 tests passed, 21 optional skips and 98.17% line coverage.
The isolated subprocess also exercises lazy submodule loading outside the
main coverage process.

## Context and Orientation

`src/relayna/consumer/context.py` implemented RabbitMQ handler contexts and
defined a retry configuration also used by Spooltail, an optional task broker.
The public package in `src/relayna/consumer/__init__.py` re-exports these types.
`src/relayna/spooltail/worker.py` accepts the policy but only requires its
attributes. No broker connection is needed for configuration.

## Compatibility Boundary

Compare against `sdk-v1.16.0`. Preserve the consumer package exports, policy
fields, defaults, validation and imports through `consumer.context` and
`consumer.task_consumer`. No task contract, wire format, broker claim,
shutdown policy or persisted state changes.

## Plan of Work

Extend `tests/test_package_export_consistency.py` to reproduce the import path
and exercise public exports. Isolate the policy from broker imports. Add a
repeatable local probe and operational guidance to `benchmarks/README.md`.

## Concrete Steps

From the repository root with Python 3.13 or 3.14 and uv available, run

    make sync
    uv run pytest -q tests/test_package_export_consistency.py
    bash .codex/skills/code-change-verification/scripts/run.sh
    make coverage

## Validation and Acceptance

Fresh Python processes can import the worker with and without retries before
FastAPI and aio-pika load. Later imports resolve the same public objects.
Formatting, lint, type checking and tests pass. Coverage meets the 98.01% gate.

## Idempotence and Recovery

Run each probe in a new interpreter to avoid reusing the module cache.
Reverting the consumer changes restores eager imports without a migration.

## Artifacts and Notes

On macOS arm64 and CPython 3.14.7, alternate the tagged and candidate
source trees in fresh interpreters. Use the same dependencies and Spooltail
0.0.8 client. Discard one warmup per case, then take the median of 15
samples timed around just the imports, following the probe in
`benchmarks/README.md`.

| Imports | sdk-v1.16.0 | Candidate |
| --- | ---: | ---: |
| Worker only | 480 ms | 487 ms |
| Retry-enabled worker and native client | 2,076 ms | 732 ms |

The host was under heavy load, so wall times are indicative. The minimal
case was similar in both runs. The retry case took about 65% less time.
The reproducible regression check verifies the loaded module set.

## Interfaces and Dependencies

Use the standard library and existing Python dependencies. Keep the optional
native client independent of the offline regression tests.
