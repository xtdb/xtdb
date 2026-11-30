---
title: Monitoring & Observability
---

XTDB offers a suite of tools & templates to facilitate monitoring and observability.
These include a **Healthz Server** for health checks, **Metrics** for performance insights, integrations with third-party monitoring systems and **Grafana** dashboards for visualizing the health and performance of XTDB nodes.

## Healthz Server

The Healthz Server is a lightweight HTTP server that provides health indicators and metrics, making it useful for monitoring in containerized and orchestrated environments.
It runs on a node that has a `healthz` block in its configuration.

### Configuration

``` yaml
healthz:
  # Port to run the Healthz Server on.
  # Default: 0, i.e. an available port chosen at startup (can be set as an !Env value).
  port: 8080
```

Anything that needs to reach the Healthz Server at a known address — a container health check, a Kubernetes probe, a Prometheus scrape target — needs the port set explicitly.
The XTDB container images and Helm charts set it to 8080.

### Health Routes

The following routes are exposed by the Healthz Server and can be used to monitor the node's status.
`/healthz/started` and `/healthz/alive` only take account of **critical** databases: the primary (`xtdb`) database, and any secondary attached with [`critical: true`](/about/dbs-in-xtdb#attachingdetaching-secondary-databases-v21).

- `/healthz/started`: Indicates whether the node has completed startup and has caught up on indexing.
    - Caught up means that, for each critical database, the node has read everything its replica log held when the node started — transactions submitted but not yet indexed by the cluster's leader don't hold it back.
    - Recommended for [**startup probes**](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/#startup-probe).
    - We recommend configuring a generous initial timeout, as it waits for indexing to stabilize.
- `/healthz/alive`: Confirms the application is running without critical errors.
    - It returns `503` if any critical database has stopped ingesting because of an error, or is more than 5 blocks behind the latest block in its object store.
    - Problems on non-critical databases are logged and counted in the `X-XTDB-Databases-Unhealthy` response header, but don't fail the check.
    - Suitable for [**liveness probes**](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/#liveness-probe).
- `/healthz/ready`: Signals that the node is ready to process requests.
    - Suitable for [**readiness probes**](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/#readiness-probe).

## Metrics

XTDB provides various metrics for monitoring the health and performance of its nodes.
These metrics are available via Prometheus and can also be integrated with cloud-based observability services.

### Prometheus Metrics

By default, XTDB nodes expose metrics in the [Prometheus](https://prometheus.io/) format.
These can be accessed at the following endpoint on the **Healthz Server**:

    <node_url>:<healthz_port>/metrics

Metrics that relate to a specific database are tagged with `db=<database-name>` (v2.2+), so dashboards can slice per database on nodes serving more than one.

### Cloud Integrations

XTDB nodes can be configured to report metrics to the following cloud-based monitoring services:

- [Azure Application Insights](../azure#monitoring)
- [AWS CloudWatch](../aws#monitoring)

## Grafana Dashboards

XTDB provides [pre-built Grafana dashboards](https://github.com/xtdb/xtdb/tree/main/monitoring/public-dashboards) for monitoring the health and performance of XTDB clusters and individual nodes.

For more information on how to set these up on Grafana, see the ["Monitoring XTDB with Grafana"](../guides/monitoring-with-grafana) guide.

## Tracing

XTDB supports distributed tracing using OpenTelemetry, providing introspection into query execution and performance.

Traces are sent via the OTLP (OpenTelemetry Protocol) HTTP endpoint to your tracing backend (e.g., Grafana Tempo, Jaeger, etc).

Tracing is disabled by default.

### Configuration

``` yaml
tracer:
  # -- required

  # Enable OpenTelemetry tracing.
  enabled: true

  # OTLP HTTP endpoint for sending traces.
  # (Can be set as an !Env value)
  endpoint: "http://localhost:4318/v1/traces"

  # -- optional

  # Service name identifier for traces.
  # (Can be set as an !Env value)
  # serviceName: "xtdb"

  # Enable tracing for queries. Default: true
  # queryTracing: true

  # Enable tracing for transactions. Default: true
  # transactionTracing: true
```

For more information on viewing and analyzing traces with Grafana, see the ["Monitoring XTDB with Grafana"](../guides/monitoring-with-grafana#distributed-tracing-with-tempo) guide.
