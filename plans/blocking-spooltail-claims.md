# Bounded waits for long-running Spooltail consumers

## Purpose and acceptance

A continuously running worker can opt into waiting at the broker for an eligible lease. A KEDA one-shot worker and existing callers retain immediate claims. Verify append, retry, expiry, concurrency, and timeout against a real broker. Verify the SDK loop, shutdown and recovery from RPC errors with its worker tests.

## Progress

- [x] File SDK issue #7 and inspect the released consumer and broker contracts.
- [x] Add broker and native-client wait support, integrate the SDK, and run verification.

## Decision log

Keep the v1.4.30 freeze perimeter and sdk-v1.15.0 default behavior. Add a keyword-only option to the continuous consumer and an additive broker RPC. A new client requesting a wait against an old broker receives an explicit unsupported-method error. Existing journal and lease formats continue to apply. Stop drains an outstanding bounded claim and any delivery it acquired.

## Surprises and discoveries

Service quotas span topics. Releasing a lease or reaching its expiry can make work on a different topic eligible.

## Verification and outcomes

The broker passed 36 Rust tests, Clippy, and its Python, gRPC, and replay acceptance suites. The SDK verification script passed formatting, lint, type checking, and 857 tests with 18 skipped. A separate SDK run against the matching live broker passed 36 tests with four skipped.

A warm local benchmark timed the start of the publish RPC to entry into the worker handler. Ten tasks per mode arrived at offsets of 25, 75, 125, 175, and 225 ms after the consumer started, with two trials per offset. The median was 131.2 ms with the default 250 ms polling interval and 10.9 ms with a 2,000 ms blocking claim. Every task reached terminal completion. This measures the worker pickup portion of the workflow.

Deploy a broker and native client with `WaitClaim` support before enabling `claim_wait_ms`. Omit the argument to return to immediate polling.
