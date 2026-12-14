# Execution plans

Use a written plan when a change spans several stages, affects compatibility
or needs a handoff. For a small, self-contained edit, go straight to the
change and its checks.

Start with the outcome a user can verify. Identify the affected files, the
released behavior to preserve and any data that must survive an upgrade.
For a transport change, identify which producer writes the message, which
worker reads it and how an older worker handles the new payload.

Break the work into independently testable steps. Give the working
directory, commands, prerequisites and expected result for each. Include
recovery steps for changes to durable data. See [AGENTS.md](AGENTS.md)
for this repository's checks.

Keep four short notes current so another contributor can resume the work.

- **Progress** records completed steps and the next action.
- **Surprises & Discoveries** captures evidence that changed the plan.
- **Decision Log** explains important tradeoffs and approvals.
- **Outcomes & Retrospective** compares the result with the goal and
  identifies anything still unverified.
