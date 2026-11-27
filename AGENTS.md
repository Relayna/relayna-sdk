# Relayna SDK Contributor Guide

The SDK lives in `src/relayna` with contract and integration tests in `tests`.
See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup.

## Policies & Mandatory Rules

### Mandatory Skill Usage

#### `$code-change-verification`

Run `$code-change-verification` before marking work complete when changes affect
runtime code, tests, packaging, or build/test behavior.

Run it when you change:

- `src/relayna/` or SDK shared utilities.
- `tests/`.
- Build or test configuration such as `pyproject.toml`, `uv.lock`,
  `Makefile`, or CI
  workflows.

You can skip `$code-change-verification` for docs-only or repo-meta changes
such as `docs/`, `README.md`, `CHANGELOG.md`, `AGENTS.md`, `.codex/`, or
`.github/`, unless a user explicitly asks to run the full verification stack.

#### `$implementation-strategy`

Before changing runtime code, exported APIs, external configuration, persisted
schemas, wire protocols, task/status/workflow contracts, route response shapes,
or other user-facing behavior, use `$implementation-strategy` to decide the
compatibility boundary and implementation shape.

Judge compatibility against the latest release tag, not unreleased branch-local
churn. Interfaces introduced or changed after the latest release tag may be
rewritten directly unless they define a released or explicitly supported durable
external state boundary, or the user explicitly asks for a migration path.

#### `$production-freeze-guard`

Relayna `v1.4.30` is the strict production freeze boundary. Before adding new
features or changing SDK public exports, exported function/class signatures,
external configuration, persisted schemas, wire protocols, task/status/workflow
contracts, route response shapes, Studio backend behavior, or Studio frontend
API/type contracts, use `$production-freeze-guard`.

Strict freeze means public API removals, signature changes, response-shape
breaks, and new exported APIs/functions are blocked unless the user explicitly
approves changing the production perimeter. The SDK freeze manifests live in `tests/freeze/`. Do not update these
manifests just to make tests pass; manifest changes are intentional review items
and must include a compatibility note in the plan, PR summary, or final handoff.

#### `$pr-draft-summary`

When a task finishes with moderate-or-larger changes, invoke
`$pr-draft-summary` in the final handoff to generate the required PR summary
block, branch suggestion, title, and draft description.

Use this by default after runtime code, tests, Studio backend/frontend behavior,
build/test configuration, or docs with behavior impact are changed. Skip it only
for trivial conversation-only work, repo-meta/doc-only tasks without behavior
impact, or when the user explicitly says not to include the PR draft block.

### ExecPlans

Use an ExecPlan when work is multi-step, spans several files, introduces a new
feature, performs a refactor, changes SDK or Studio architecture, affects
compatibility-sensitive behavior, or is likely to take more than about an hour.

Start with the template and rules in `PLANS.md`. Keep the plan self-contained
and update the living sections as work proceeds:

- Progress
- Surprises & Discoveries
- Decision Log
- Outcomes & Retrospective

Call out compatibility risk early only when the change affects behavior shipped
in the latest release tag or a released or explicitly supported durable external
state boundary. Do not treat branch-local interface churn or unreleased post-tag
changes as breaking by default; prefer direct replacement over compatibility
layers in those cases.

If the plan changes public SDK imports, task/status/workflow contracts, route
response shapes, Redis or RabbitMQ persisted/wire formats, serialized state, or
Studio backend/frontend behavior, use `$implementation-strategy` before editing
code and record the decision in the ExecPlan.

If you intentionally skip an ExecPlan for complex work, note why in your
response so reviewers understand the choice.

### Preserve User Work

The working tree may contain local changes that you did not make. Do not revert,
overwrite, or reformat unrelated changes. Read the affected files first and make
the smallest change that satisfies the task.

### Pre-Push and PR Checks

Run the component verification script and the following local checks before
pushing.

```bash
make format
make lint
make typecheck
make coverage
```

### Compatibility

Relayna is split into a public SDK and a separate Studio control plane. Treat
public SDK imports, task/status/workflow contracts, route response shapes, and
documented behavior as compatibility-sensitive. Call out compatibility risk
early when a change alters released behavior or persisted data shapes.

Use `$implementation-strategy` before editing compatibility-sensitive behavior.
Prefer direct replacement for unreleased branch-local interfaces, and preserve
compatibility or add migration coverage when a change crosses a released SDK,
Studio API, persisted data, or wire-protocol boundary.

Use `$production-freeze-guard` first for feature work or public-surface changes.
The current frozen production boundary is `v1.4.30`, and the default answer to
new public API or exported function additions is no unless explicitly approved.
