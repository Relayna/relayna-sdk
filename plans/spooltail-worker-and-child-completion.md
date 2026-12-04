# Spooltail worker startup, child completion, and blocking claims

This ExecPlan follows `PLANS.md`. Its Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective sections track the implementation and evidence for Relayna SDK issues #5–#7.

## Purpose / Big Picture

A one-shot Spooltail worker can import the Relayna consumer without loading FastAPI or RabbitMQ. A parent task can await terminal child results through a resumable broker subscription while processing feedback. A continuously running worker can opt into bounded server-side claims and receive newly eligible work promptly.

## Progress

- [x] (2026-12-04 16:04Z) Read issues #5–#7 and inspect the `sdk-v1.15.0` and Spooltail `v0.0.7` contracts.
- [x] (2026-12-04 16:08Z) Implement lazy imports, resumable child completion, and the continuous worker option. Verify the companion broker and native-client changes and open [Spooltail PR #22](https://github.com/Relayna/relayna-spooltail/pull/22).
- [x] (2026-12-04 16:09Z) Run SDK verification and live broker regressions, measure imports and idle pickup, and prepare the SDK pull request.

## Surprises & Discoveries

The Spooltail package loaded FastAPI through its router and cancellation exports. Importing `RetryPolicy` from the RabbitMQ consumer package pulled in RabbitMQ even though the Spooltail worker uses the name only in an annotation. The Tara2 page-worker entry point still imports FastAPI and `aio_pika` through application dependencies. The broker already supports resumable per-task subscriptions, including explicit cursor gaps. Service lease quotas span topics, so a claim can become eligible when work on another topic settles or expires.

## Decision Log

- 2026-12-04, Codex. Use lazy package exports for the web helpers and a type-only import for the worker annotation. Preserve all released package imports.
- 2026-12-04, Codex. Add an awaitable for one child over the existing native gRPC subscription. A parent owns concurrency, cancellation, and revision selection. Corrections to the application’s result state remain application-owned.
- 2026-12-04, Codex. Use a distinct broker `WaitClaim` RPC so existing clients retain immediate `Claim` semantics and an old broker rejects the opt-in explicitly. Graceful stop lets a bounded claim settle and finishes any delivery it acquires.
- 2026-12-04, Codex. Index pending and retry lease deadlines by topic and group so a waiting claim can find the next deadline without scanning settled leases.

## Outcomes & Retrospective

The verification script passed formatting, lint, type checking and the SDK suite. Python 3.13 and 3.14 each reported 871 passed, 21 skipped, and 98.18% line coverage. A separate Spooltail run passed all 73 tests using the companion broker and client, including a parent that replaces a child after receiving feedback. The released 0.0.7 broker handled immediate claims and child completion, and rejected the new wait RPC with `UNIMPLEMENTED`. The SDK wheel, source archive, release metadata, and strict docs build also verified. The companion passed 36 Rust tests, Clippy, and the Python SDK, gRPC, and replay acceptance suites.

## Context and Orientation

`src/relayna/spooltail/worker.py` claims work leases, renews them during execution, and atomically stores terminal status with successful settlement. `run_once()` supports one-shot jobs. `run_forever()` serves a resident worker. A broker subscription reads a task's retained status history and follows changes after an exclusive event ID. A replay gap signals that the requested event ID is unavailable.

The companion `Relayna/relayna-spooltail` repository owns the broker, gRPC schema and native Python client. The SDK installer continues to target the published native SDK. The blocking option requires a broker and native client that implement `WaitClaim`.

## Compatibility Boundary

The latest released SDK is `sdk-v1.15.0` and the latest released companion is Spooltail `v0.0.7`. Preserve released imports, the immediate one-shot claim, the default polling loop, and existing status and lease formats. The new helper, run-loop keyword and broker RPC are additive.

## Plan of Work

Implement lazy package exports in `src/relayna/spooltail/__init__.py`, the wait helper in `src/relayna/spooltail/completion.py`, and the blocking run-loop option in `src/relayna/spooltail/worker.py`. Extend the SDK tests to exercise fresh interpreter imports, wait resumption and cancellation, and worker shutdown. Document how a feedback-aware parent can replace an obsolete child watch. Verify the companion broker with competing claims, deadlines, retries, expiry, quotas, and older clients.

## Concrete Steps

From the SDK root, run `make sync`, `bash .codex/skills/code-change-verification/scripts/run.sh`, and `make coverage`. Run the broker project’s Rust and Python acceptance tests with the matching client. Start an isolated broker and rerun the SDK's Spooltail tests with `SPOOLTAIL_TEST_TARGET` set.

## Validation and Acceptance

Fresh interpreter tests verify worker imports skip web and RabbitMQ modules while released exports resolve. Child regressions cover retained and concurrent terminal status, failure, cancellation, reconnect from a cursor, replay gaps, and release on revision replacement. Blocking-claim tests prove timeout, append, delayed retry, expired leases, competing consumers, graceful stop, and old-version behavior. Report fresh-process import medians for a minimal and representative worker, and measure broker pickup separately from startup and handler work. The SDK coverage report must pass the existing 98.01% gate.

## Idempotence and Recovery

Repeat live tests against a temporary journal and use distinct topics per test. A parent cancels and awaits obsolete watches before discarding their results. Retry a lost status subscription from its last seen event ID. On a replay gap, let the calling application decide how to recover. Deploy the new broker and native client before enabling blocking claims. Omitting the new keyword restores polling.

## Artifacts and Notes

The import probe used the local `tara2-spooltail-worker:aks-feedback-seal` image and 12 fresh Python 3.13 processes per variant and workload, alternating SDK sources from `9cf9b4e` and this patch. Each process measured time around the import statement.

| Import | Before | After |
| --- | ---: | ---: |
| `from relayna.spooltail import SpooltailTaskConsumer` | 1,659.8 ms | 494.2 ms |
| `import app.worker.spooltail_page_job` | 2,969.5 ms | 2,977.1 ms |

The idle pickup probe used a warm local release broker over loopback gRPC. Each mode processed 20 tasks, with four trials per arrival delay of 25, 75, 125, 175 and 225 ms after the worker loop started. The median from the start of the publish RPC to entry into the handler was 129.2 ms with 250 ms polling and 9.2 ms with a 2,000 ms blocking claim. All deliveries settled. The probe starts with a warm worker and stops timing before handler work.

## Interfaces and Dependencies

The completion helper consumes the native client's `latest()` and `subscribe()` methods. The blocking worker option uses the native client's `claim(..., wait_ms=...)` and the broker's additive `WaitClaim` RPC.
