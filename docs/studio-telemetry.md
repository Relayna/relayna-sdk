# Connect service telemetry to Studio

Start with [service registration and capabilities](getting-started.md#studio-compatibility).
Use these examples when you already collect logs, metrics or traces.
Replace the sample service names, namespaces and URLs with values reachable
from the Studio backend. Omit any provider you have not configured.
[Studio owns provider profiles and credentials](https://github.com/Relayna/relayna-studio/blob/main/docs/studio-observability-profiles.md).

## Studio Loki log configuration

Studio does not pull logs from Relayna service routes. Instead, the registered
service record in Studio carries a `log_config` that tells Studio how to query a
supported log backend such as Loki.

For AKS deployments, the common pattern is:

- one stable `service` label shared by all pods that belong to a logical Relayna
  service
- one `app` label that distinguishes emitters such as API, worker, and
  aggregation pods
- a configurable pod selector when operators need the Service Pods panel to
  filter Loki logs down to one Kubernetes pod; the default is a `pod` label, but
  AKS/Alloy deployments can target labels such as `instance`
- task identifiers embedded in the log line text instead of a Loki label

Example registration payload for a checker service:

```json
{
  "service_id": "checker-service",
  "name": "Checker Service",
  "base_url": "http://checker-service-api.default.svc.cluster.local:8000",
  "environment": "prod-aks",
  "tags": ["checker", "aks"],
  "auth_mode": "internal_network",
  "log_config": {
    "provider": "loki",
    "base_url": "http://loki.default.svc.cluster.local:3100",
    "tenant_id": null,
    "service_selector_labels": {
      "namespace": "default",
      "service": "checker-service"
    },
    "source_label": "app",
    "pod_label": "instance",
    "pod_match_mode": "regex",
    "pod_value_template": "{namespace}/{pod}:.*",
    "task_match_mode": "contains",
    "task_match_template": "{task_id}",
    "task_id_label": null,
    "correlation_id_label": "correlation_id",
    "level_label": "level"
  }
}
```

That configuration means:

- service page log queries start from
  `{namespace="default",service="checker-service"}`
- source/app filtering adds `app="checker-service-api"` or another discovered
  app value
- pod filtering adds `instance=~"default/<pod-name>:.*"` when the operator
  selects a current pod in the Service Pods panel; omit these pod fields to keep
  the default `pod="<pod-name>"` selector
- task page log queries match the task id inside the line text, for example
  `{namespace="default",service="checker-service"} |= "task-123"`
- Studio can still layer `correlation_id`, `level`, `from`, and `to` filters on
  top when those fields are available

These queries assume a local Studio backend on port 8000 with the sample
service registered and access already configured. Use a task ID and time
window from your local data. If Studio requires authentication, use its
authenticated console or an authorized client. The SDK worker does not
serve these routes.

```bash
curl -fsS "http://localhost:8000/studio/services/checker-service/logs?limit=20"
curl -fsS "http://localhost:8000/studio/services/checker-service/logs?limit=20&source=checker-service-api"
curl -fsS "http://localhost:8000/studio/tasks/checker-service/task-123/logs?limit=50&from=2026-04-22T10:00:00Z&to=2026-04-22T10:15:00Z"
```

Check for log entries matching the selected service, source and time range.
For an empty result, check the selector labels and time window before
changing the service configuration.

- Studio backend egress to registered service URLs, Loki URLs, Prometheus URLs,
  and Tempo URLs is
  controlled by `RELAYNA_STUDIO_CAPABILITY_REFRESH_ALLOWED_HOSTS` and
  `RELAYNA_STUDIO_CAPABILITY_REFRESH_ALLOWED_NETWORKS`; for AKS DNS, allow
  suffixes such as `.svc.cluster.local`
- on the service page, Studio first queries at service scope, then discovers
  app/source values from the returned log streams
- on the task page, Studio derives an automatic time window from the task
  lifecycle when it can identify a queued-to-terminal period
- operators can override the task log time window manually when the automatic
  window is too narrow or no timeline data is available
- if your logs do not carry `task_id` as a Loki label, use
  `task_match_mode="contains"` or `task_match_mode="regex"` instead of
  `task_id_label`
- for Loki-backed services, prefer JSON log output such as `structlog` with a
  JSON renderer so Studio can pretty-print structured log objects and arrays
  while still falling back to plain text for legacy log lines
- Task Search also uses the Loki fallback for single `task_id` or
  `correlation_id` lookups when the retained Redis index has no match. With
  JSON log lines, fallback results can derive `task_id` and `correlation_id`
  from the log body even when those fields are not Loki labels. For single
  `task_id` searches without `log_config.task_id_label`, fallback queries add a
  Loki text filter for the requested task id.
- Studio pull-sync is the default event ingestion path; direct push ingestion
  requires `RELAYNA_STUDIO_PUSH_INGEST_ENABLED=true`
- Relayna `v1.4.28` stores `GET /events/feed` in an indexed Redis feed and
  Studio uses a one-event head probe to avoid downloading full pages while a
  service is idle

The Studio registration UI exposes AKS-friendly fields for:

- service label key
- service label value
- app label key
- log pod label
- log pod match mode
- log pod value template

Under the hood those map back into the generic `log_config` fields shown above,
so non-AKS deployments can still use the same backend contract.

## Studio metrics and trace configuration

Studio can also query Prometheus and Tempo when a registered service includes
`metrics_config` and `trace_config`.

Prometheus integration covers two metric classes:

- Kubernetes pod/container metrics from cAdvisor and kube-state-metrics, shown
  at service scope, per-pod scope, and over a task lifecycle window. Studio
  resolves `service_selector_labels` through `kube_pod_labels` and joins
  platform metrics by namespace and pod. Studio reduces filtered ownership to
  one series per join key, so stale UID or scrape-label variants cannot create
  many-to-many Prometheus joins. The service detail page includes a dedicated
  Pod Metrics panel with CPU, memory, network, restart, OOMKilled, readiness,
  and phase graphs across all current service pods.
- Relayna runtime metrics from API and worker `/metrics` endpoints, shown as
  aggregate throughput, failure, retry, DLQ, queue, status, and observation
  charts

Tempo integration covers optional trace correlation. Relayna propagates W3C
`traceparent` and `tracestate` through RabbitMQ headers, but tracing is no-op
until the application configures an OpenTelemetry SDK and exporter. Studio
discovers trace IDs from task detail/log data and queries Tempo through:

```text
GET /studio/tasks/{service_id}/{task_id}/traces
```

Example provider config:

```json
{
  "metrics_config": {
    "provider": "prometheus",
    "base_url": "http://prometheus.observability.svc.cluster.local:9090",
    "namespace": "default",
    "service_selector_labels": {
      "service": "checker-service"
    },
    "runtime_service_label_value": "checker-service",
    "namespace_label": "namespace",
    "pod_label": "pod",
    "container_label": "container",
    "step_seconds": 30,
    "task_window_padding_seconds": 120
  },
  "trace_config": {
    "provider": "tempo",
    "base_url": "http://tempo.observability.svc.cluster.local:3200",
    "public_base_url": null,
    "tenant_id": null,
    "query_path": "/api/traces/{trace_id}"
  }
}
```

For the full Loki, Alloy, Prometheus, and Tempo service example, see
[AKS observability](aks-observability.md).
