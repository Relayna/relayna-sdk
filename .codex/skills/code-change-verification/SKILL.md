---
name: code-change-verification
description: Run the mandatory Relayna verification stack when changes affect SDK or Studio backend runtime code, tests, packaging, or build/test behavior.
---

# Relayna SDK verification

Run the repository verification stack for Python source, test, build, or
packaging changes.

```bash
make sync
bash .codex/skills/code-change-verification/scripts/run.sh
```

Use the relevant CI build, coverage, image, and migration checks for changes
that affect those areas. Fix failures before pushing and rerun the checks.
