# Security Exceptions

Relayna CI fails on high or critical dependency, filesystem, image, secret, and
static-analysis findings unless an exception is explicitly documented.

Document every entry added to `.trivyignore.yaml`, `.gitleaks.toml`, `.semgrep.yml`,
or a dependency-audit exception file here with:

- finding ID or rule name
- owner
- affected component
- reason
- tracking link
- expiration date

## Historical Studio exception

This exception has expired. Consult
[Studio](https://github.com/Relayna/relayna-studio) for current frontend policy.

### GHSA-qwww-vcr4-c8h2

- Owner: Relayna maintainers
- Affected component: Studio frontend `react-router` and `react-router-dom`
- Reason: At the time of the exception, the client-only Studio application
  used `BrowserRouter` and did not use the affected React Server Components
  APIs. The patched `react-router` 8.3.0 required newer Node and React
  versions and had no matching `react-router-dom` release.
- [Original tracking PR](https://github.com/Relayna/relayna/pull/111)
- Expiration date: 2026-08-28
- Historical scope covered the Studio npm audit and lockfile scan.
