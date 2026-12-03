# Spooltail task feedback and cancellation

This ExecPlan follows [PLANS.md](../PLANS.md). Keep Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective current as the work proceeds.

## Purpose / Big Picture

An application should be able to submit a task, request a stop for that task, and send new requirements while watching it run. A Relayna worker should use the original task ID to recover accepted requests and report how it handled them. Relayna SDK issues [#1](https://github.com/Relayna/relayna-sdk/issues/1) and [#2](https://github.com/Relayna/relayna-sdk/issues/2) track this work.

## Progress

- [x] (2026-12-01) Read the two open issues and checked the SDK, broker, and Cell contracts.
- [x] (2026-12-01) Received approval for opt-in Spooltail APIs and removal of repository freeze protection.
- [x] (2026-12-01) Implemented request submission, capability discovery, and authenticated WebSocket access.
- [x] (2026-12-01) Implemented isolated-process cancellation, feedback replay and outcomes, and client reconnect handling.
- [x] (2026-12-01) Passed the SDK verification stack and end-to-end checks with the preview broker. Prepared one SDK pull request covering both issues.
- [x] (2026-12-02) Added an active-attempt API for one retained feedback page so Tara2 can reconcile before subscribing to live updates.
- [x] (2026-12-02) Passed focused, full-suite, and disposable-broker tests for retained history and built a local SDK wheel for Tara2.
- [x] (2026-12-02) Implemented and verified the SDK binding for the broker's lease-fenced feedback seal and built a local integration wheel.
- [x] (2026-12-02) Documented Spooltail infrastructure and verified the runnable report steering example with the pinned preview broker and native client.
- [x] (2026-12-02) Pinned the published Spooltail 0.0.7 wheel for SDK 1.15.0 and verified the installer and live broker integrations.

## Surprises & Discoveries

Spooltail's merged terminal cancellation support allows recording `cancelled` while settling the lease. Spooltail PR #17 adds a broker cancellation RPC for graceful intent. Its record has no mode field. PR #18 adds `send_control`, which can atomically store a payload with a fixed ID and reject changes to an existing request.

The Cell launcher can leave its workload running when the launcher itself is killed. The existing exchange establishes the Cell workload identity only in the final response. An SDK-supervised isolated process can provide a stop guarantee for its own process within the worker's lifetime.

The starting SDK test run covers 97.91% of lines. The former whole-percent display rounds this to 98%.

The split Tara2 aggregator needs a finite retained page for recovery and finalization. The existing live iterator can wait for new feedback after replay. Spooltail already exposes a bounded gRPC history operation with the same exclusive cursor.

Reading retained feedback and writing an external artifact leave time for another broker acceptance. The agreed native contract exposes a durable seal tied to the active lease and the caller's last resolved feedback ID.

## Decision Log

- 2026-12-01, Codex. Keep the existing client and empty-body graceful path available. When an atomic graceful broker RPC is supported, use it. Opt-in cancellation modes use the preview broker's atomic control operation and a single stable `cancel` event ID for all modes.
- 2026-12-01, Codex. Keep the browser-facing feedback gateway on the SDK service. The service supplies an authorization callback and deployment-owned topic names. The broker connection stays within the trusted deployment boundary.
- 2026-12-01, Codex. Limit hard cancellation to the new SDK-supervised process profile, with graceful support retained for local handlers and Cell. Follow the user's explicit instruction to remove freeze protection and retain the general compatibility guidance.
- 2026-12-02, Codex. Expose one validated page through `SpooltailTaskContext.feedback_history`. Both feedback reads use the existing broker record shape. The page read stays independent of any open iterator, and the caller can resume the iterator after the page's last feedback ID. The addition builds on the unreleased feedback APIs after `sdk-v1.14.0` and preserves the worker settlement path.
- 2026-12-02, Codex. Add an opt-in context method backed by the agreed native seal operation. Preserve the released `sdk-v1.14.0` path for legacy native clients and unsealed work by sending the completion keyword only on sealed successes. The broker owns seal durability and admission. Application handlers own feedback reconciliation and idempotent external writes.
- 2026-12-02, Codex. Use a single-process report demo with a real loopback broker so readers can follow submission, lease execution, live progress, steering receipts, and atomic finalization without application-specific infrastructure.
- 2026-12-02, Codex. Pin the release wheel in the existing optional installer for SDK 1.15.0. Preserve the installer command and digest verification workflow, and keep Spooltail out of the default SDK dependencies.

## Outcomes & Retrospective

The SDK suite passed on Python 3.13 and 3.14 with 837 tests passing, 17 skipped, and 98.16% line coverage. The preview-broker suite passed 56 tests, including verified hard and automatic cancellation, status and SSE agreement, task-scoped feedback authorization, reconnect after receipt loss, and replay on a replacement worker after an abrupt broker restart. Distribution and strict documentation builds passed. Extended modes and feedback require a broker that supports `send_control`. Graceful-only services can continue on the legacy broker contract.

The retained-history follow-up passed 848 SDK tests with 17 skipped and 98.16% line coverage. The focused tests passed on Python 3.13. The disposable broker restart test passed with native client 0.0.1 from source and with the built Relayna wheel installed alongside Tara2's released native client 0.0.5. It verified the exclusive cursor, retention gap reporting, and live delivery after the final retained ID.

The feedback-seal follow-up passed 855 SDK tests with 18 skipped and 98.16% line coverage. The installed wheel passed focused tests on Python 3.13. A disposable broker and native client built from a snapshot of the coordinated changes passed both live restart tests, including recovery of the same finalization ID after the broker restarted and a replacement worker claimed the parent.

The report example ran against Spooltail commit `49f94f7c51ba0c97785cce0b2402ef6cc34543ec`. It printed the broker receipt, the worker's applied outcome, and the path to a sealed report titled `Weekly metrics`. An exact retry reused the same file and a different payload under the same finalization ID was rejected.

The release verification passed 855 SDK tests with 18 skipped and 98.16% line coverage. The published 0.0.7 wheel matched the GitHub release digest and installed in a disposable environment. The tagged broker and wheel passed all 57 focused tests, including cancellation, feedback replay, and seal recovery across a broker restart. The steering example produced the expected report. Strict docs, distribution checks, and SDK 1.15.0 release metadata validation passed.

## Context and Orientation

In the Relayna SDK worktree, `src/relayna/spooltail/fastapi.py` exposes submission, status, history, and SSE. `src/relayna/spooltail/worker.py` runs a task under a renewable broker lease. `src/relayna/spooltail/profiles.py` adapts local handlers and the Cell launcher. Spooltail stores one work event per task, retained status events, and optional task-specific control records. The Python gRPC client reads and settles work. The independent WebSocket endpoint can carry status and feedback on one socket.

## Compatibility Boundary

The latest SDK release is `sdk-v1.14.0`. Preserve the existing task/status records, optional backend installation, and standalone graceful cancellation contract. Treat a retained cancellation record with no mode payload as graceful. Keep feature activation on the Spooltail service and worker configuration.

## Plan of Work

Add a deployment-owned cancellation mode policy to the Spooltail router and a grace period to its worker. Connect hard and auto stops to a runtime that can verify process exit. Add an optional WebSocket client, an authenticated service relay, and worker APIs for ordered feedback and correlated status outcomes. Add unit tests for invalid commands, tenant access, disconnection, stop races, and expired cursors. Exercise supported paths against the preview broker.

## Concrete Steps

Run `make sync`, `bash .codex/skills/code-change-verification/scripts/run.sh`, `make coverage`, and `uv run coverage report --precision=2 --fail-under=98.01` from the SDK worktree. Test the upstream preview binary at commit `512c1df7f79e6e0b0bc8a8a5a82536e8871993ee` with local HTTP/WebSocket and gRPC listeners. Use the existing optional Spooltail installer for legacy client tests.

## Validation and Acceptance

The SDK suite must pass with measured line coverage above 98%. Verify graceful cancellation and both process stop modes, 202 acceptance with repeat and conflict behavior, tenant-scoped feedback authorization, interleaved status and control receipts, reconnect using the independent status cursor, feedback replay, and worker outcomes through task history. Browser writes must respect the service Origin and Host policy. Document the preview broker and the process lifetime boundary.

## Idempotence and Recovery

Re-run verification against fresh test tasks or a fresh broker data directory. Retried requests reuse their original event IDs and bodies. Supervisors persist their checkpoint only after they can recover or deduplicate the effect. The status history exposes broker acceptance and worker outcomes independently.

## Artifacts and Notes

The issue PR will include SDK changes, documentation, and regression tests. The preview broker checkout and its runtime data remain local fixtures.

## Interfaces and Dependencies

The existing Spooltail gRPC client remains the worker transport. The optional `spooltail` SDK extra provides the WebSocket client transport. Advanced cancellation and feedback require an atomic `send_control`-capable broker. The SDK service uses a trusted broker WebSocket URL and an authorization callback for external users.
