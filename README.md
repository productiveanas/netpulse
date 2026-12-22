<p align="center">
  <img src="assets/cover.png" alt="NetPulse — High-speed telemetry that never drops a signal" width="100%" />
</p>

# NetPulse — Reliable High-Throughput Event & Telemetry Ingestion

[![CI](https://github.com/productiveanas/netpulse/actions/workflows/ci.yml/badge.svg)](https://github.com/productiveanas/netpulse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-2563EB.svg)](LICENSE)

**Collect high-volume system logs and metrics without dropping data during traffic spikes. Fast, self-hosted, built for heavy load.**

> **The Problem It Solves:** When a company's servers hit a sudden traffic spike or outage, logs and performance metrics flood in all at once. Naive monitoring servers either swallow everything into RAM until they crash (losing data silently) or drop requests without warning. **NetPulse protects Site Reliability, Platform, and Backend teams from silent data loss during traffic spikes.**

---

## What NetPulse Does (In Plain English)

NetPulse sits between your running services and your database/monitoring stack. It accepts batches of operational events (latencies, error rates, CPU spikes, warnings) over **HTTP/JSON** or **gRPC**, validates every event strictly, places valid batches into a **bounded safety queue**, and writes them cleanly to **Redis Streams** and **PostgreSQL** in fast background batches.

When traffic exceeds what downstream storage can safely handle, NetPulse **never crashes or silently loses accepted data**—it immediately replies with a clear **`429 Too Many Requests`** (or gRPC **`ResourceExhausted`**) so clients know to back off and retry, while flushing **100% of already-accepted events** before shutting down.

### Who It Helps
- **SRE & On-Call Teams:** Keep critical alerts and metrics flowing during outages with live Prometheus `/metrics` and OpenTelemetry traces.
- **Platform & Backend Engineers:** Drop in a clean, self-contained Go ingestion gateway backed by PostgreSQL, Redis Streams, Docker, Kubernetes/Helm, and AWS Terraform.
- **Security & Reliability Auditors:** Strict payload limits, severity allowlists, finite-number checks, and zero unbounded memory queues.

---

## Architecture Overview

```text
  Services / Agents
   ├── HTTP/JSON  (POST /api/v1/events) ──┐
   └── HTTP/2 gRPC (IngestBatch)        ──┤
                                          ▼
                        ┌──────────────────────────────────┐
                        │  Strict Validation + 2 MiB Cap   │  ── invalid ─▶ 400 / InvalidArgument
                        └──────────────────────────────────┘
                                          ▼
                        ┌──────────────────────────────────┐
                        │  Bounded Intake Queue (Channel)  │  ── full    ─▶ 429 / ResourceExhausted
                        └──────────────────────────────────┘
                                          ▼
                        ┌──────────────────────────────────┐
                        │  Concurrent Go Worker Pool       │  (batch by size or flush timer)
                        └──────────────────────────────────┘
                                 │                 │
                                 ▼                 ▼
                    Redis Streams / WAL      PostgreSQL / JSONL
                    (durable buffer)         (CopyFrom batch insert)
                                 │
                                 ▼
              Prometheus /metrics  +  OpenTelemetry Traces
```

### Key Engineering Safeguards
- **Dual Transport:** Real HTTP/JSON API (`:8080`) + real HTTP/2 gRPC server (`:9090`) matching [`proto/telemetry.proto`](proto/telemetry.proto).
- **Explicit Backpressure (No OOM Crashes):** Non-blocking bounded channel immediately returns `429` / `ResourceExhausted` when saturated instead of growing RAM without limit.
- **Zero-Loss Graceful Drain:** On `SIGINT`/`SIGTERM`, intake closes first and background workers flush **100% of already-accepted events** before exiting.
- **Flexible Durable Storage:** Uses **Redis Streams + PostgreSQL (`pgx CopyFrom`)** in production/Docker Compose, and automatically switches to a **group-commit Write-Ahead Log (`WAL`) + JSONL store** when running standalone locally.
- **Full Observability:** Isolated Prometheus registry at `GET /metrics` (`netpulse_events_ingested_total`, `netpulse_events_flushed_total`, `netpulse_events_rejected_total`, `netpulse_queue_depth`, latency histograms) + OpenTelemetry tracing spans.
- **Production Deployment Included:** Multi-stage non-root `Dockerfile`, `docker-compose.yml` (NetPulse + PostgreSQL 16 + Redis 7 + Prometheus), AWS ECS Fargate **Terraform** module (`deploy/terraform/`), **Kubernetes Helm chart** with HPA (`deploy/helm/netpulse/`), and **GitHub Actions CI** with live Postgres + Redis services and `go test -race`.

---

## Real Measured Benchmarks (Windows Laptop, Local Standalone Mode)

All numbers below were measured directly against the compiled `netpulse-server` binary running locally with group-commit WAL + JSONL durability (`WORKERS=8`, `QUEUE_CAPACITY=4096`, `BATCH_SIZE=256`, `WAL_SYNC_MODE=group`):

| Benchmark Tool | Workload | Throughput | Latency | Outcome |
|---|---|---|---|---|
| **Go gRPC Loadgen** (`cmd/loadgen`) | 8 concurrent workers · 400 batches × 25 events (**10,000 events**) | **`49,618 events/sec`** (`1,984.7 batches/sec`) | `p50: 3.3ms` · **`p95: 6.9ms`** · `p99: 21.8ms` | **`0` errors** (`202ms` total) |
| **Grafana `k6` v2.4.0** (`loadtest/k6.js`) | 20 looping VUs · 20s surge (**26,840 HTTP requests**, `102 MB` sent) | **`15,223 events/sec` accepted** (**`304,475` events accepted**) | **`p95: 24.52ms`** overall (`30.96ms` on `202`s) | Backpressure triggered cleanly (`429` under `33.5k/s` surge); **`0` crashes / `0` OOM** |

> **Why group-commit matters:** In our first `k6` run with per-batch `fsync` (`WAL_SYNC_MODE=always`), Windows NTFS disk syncing capped acceptance at `4,596 events/sec` (with `429` backpressure protecting memory). Switching to `WAL_SYNC_MODE=group` (50ms background group commit + larger `256`-event batches) lifted sustained local disk throughput **3.3× to `15,223 events/sec`**, while production deployments use Redis Streams + PostgreSQL `CopyFrom`.

---

## Quick Start

### 1. Run Unit & Integration Tests
```bash
go vet ./...
go test -v ./...
# On Linux / CI (with CGO):
go test -race -v ./...
```

### 2. Run Locally (Zero Docker Required)
```bash
go run ./cmd/server
# HTTP API: http://127.0.0.1:8080
# gRPC API: 127.0.0.1:9090
# Metrics:  http://127.0.0.1:8080/metrics
```

### 3. Run the Full Production Stack (Docker Compose)
```bash
docker compose up --build
# Starts NetPulse + PostgreSQL 16 + Redis 7 + Prometheus (http://127.0.0.1:9091)
```

### 4. Reproduce the Real Benchmarks
```bash
# HTTP ramp test (Grafana k6)
k6 run -e BASE_URL=http://127.0.0.1:8080 -e BATCH_SIZE=25 loadtest/k6.js

# Concurrent gRPC benchmark
go run ./cmd/loadgen -grpc 127.0.0.1:9090 -workers 8 -batches 400 -batch-size 25
```

---

## How to Use NetPulse (By Role)

### 1. SRE & On-Call Operations Users
Once NetPulse is running (`http://127.0.0.1:8080`), monitor service health and saturation in plain view without touching code:
- **Live Status Overview:** Open `http://127.0.0.1:8080/` in your browser to see the active broker (`redis` or `wal`), store (`postgres` or `jsonl`), `queue_depth / queue_capacity`, and cumulative `accepted`, `flushed`, and `rejected` counts.
- **Health vs. Readiness Probes:**
  - `GET /healthz` returns `200 OK` while the process is alive.
  - `GET /readyz` automatically flips to **`503 Service Unavailable`** once queue utilization reaches **≥ 98%**, telling load balancers to route new traffic to healthier replicas before requests start hitting `429`.
- **Prometheus Dashboards & Alerts:** Point Prometheus (bundled at `http://127.0.0.1:9091` under Docker Compose) at `GET /metrics` and watch:
  - `netpulse_events_ingested_total` — accepted event rate
  - `netpulse_events_flushed_total` — durably persisted event rate
  - `netpulse_events_rejected_total{reason="queue_full"}` — backpressure triggers (page if sustained)
  - `netpulse_queue_depth` — real-time intake buffer pressure

### 2. Developers / Integrators

**Send a valid event batch (`POST /api/v1/events`):**
Valid severities: `debug`, `info`, `warn`, `error`, `critical`. Max `500` events per batch and `2 MiB` body size.
```bash
curl -i -X POST http://127.0.0.1:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{
    "events": [
      {
        "service": "checkout-api",
        "host": "prod-eu-1",
        "metric": "latency_ms",
        "value": 42.8,
        "severity": "info",
        "tags": { "route": "/pay" }
      },
      {
        "service": "checkout-api",
        "host": "prod-eu-1",
        "metric": "error_rate",
        "value": 0.03,
        "severity": "warn"
      }
    ]
  }'
```
Expected response (`202 Accepted`):
```json
{ "accepted": 2, "batch_id": "...", "status": "queued" }
```

**Inspect recently flushed events (`GET /api/v1/events/recent`):**
```bash
curl -s "http://127.0.0.1:8080/api/v1/events/recent?limit=10"
```

**Verify strict rejection (`400 Bad Request`) on invalid severity or unknown fields:**
```bash
curl -i -X POST http://127.0.0.1:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{"events":[{"service":"api","host":"h1","metric":"cpu","value":0.5,"severity":"invalid"}]}'
```

**Observe intentional backpressure (`429 Too Many Requests` + `Retry-After: 1`):**
Restart with a tiny queue (`QUEUE_CAPACITY=1 WORKERS=1 go run ./cmd/server`) and fire a burst with `k6 run -e BASE_URL=http://127.0.0.1:8080 -e BATCH_SIZE=25 loadtest/k6.js` — saturated callers immediately receive HTTP `429` with `Retry-After: 1` instead of crashing the server.

**Send events over HTTP/2 gRPC (`:9090`):**
Generate stubs from [`proto/telemetry.proto`](proto/telemetry.proto) or run the built-in Go load generator:
```bash
go run ./cmd/loadgen -grpc 127.0.0.1:9090 -workers 8 -batches 400 -batch-size 25
```

### 3. DevOps / Platform / Self-Hosters

**Environment Variables (`internal/config/config.go`):**

| Variable | Default | Purpose |
| --- | --- | --- |
| `HTTP_ADDR` | `:8080` | HTTP/JSON API & Prometheus `/metrics` listen address |
| `GRPC_ADDR` | `:9090` | HTTP/2 gRPC `IngestBatch` listen address |
| `WORKERS` | `4` | Concurrent background batch flush workers |
| `QUEUE_CAPACITY` | `1024` | Bounded intake channel size before returning `429` |
| `BATCH_SIZE` | `256` | Events accumulated per background flush batch |
| `FLUSH_INTERVAL_MS` | `100` | Max wait before flushing a partial batch |
| `REDIS_ADDR` | *(empty)* | Enable Redis Streams buffer (falls back to local WAL when unset) |
| `REDIS_STREAM` | `netpulse:events` | Redis Stream key name |
| `REDIS_MAXLEN` | `200000` | Approximate max stream entries retained |
| `POSTGRES_DSN` | *(empty)* | Enable PostgreSQL `CopyFrom` sink (falls back to JSONL when unset) |
| `DATA_DIR` | `./data` | Directory for standalone WAL and JSONL files |
| `WAL_SYNC_MODE` | `group` | Local durability mode (`group` 50ms sync or `always` per-batch fsync) |
| `OTEL_STDOUT` | *(unset)* | Set to `1` to emit OpenTelemetry trace spans to stdout |
| `RECENT_LIMIT` | `200` | In-memory ring buffer size served by `/api/v1/events/recent` |

**Deployment Options:**
```bash
# Local full stack (NetPulse + PostgreSQL 16 + Redis 7 + Prometheus)
docker compose up --build

# Kubernetes (Deployment, Service & HorizontalPodAutoscaler)
helm install netpulse ./deploy/helm/netpulse

# AWS ECS Fargate (Terraform plan)
cd deploy/terraform && terraform init && terraform plan
```

### 4. Reviewers / Hiring Managers (60-Second Check)
```bash
go vet ./...
go test -v ./...
go run ./cmd/server &
go run ./cmd/loadgen -grpc 127.0.0.1:9090 -workers 8 -batches 400 -batch-size 25
```
Expected result: `4/4` tests pass, `0` vet warnings, and gRPC ingestion completes with `0` errors.

---

## Project Layout

```text
netpulse/
├── cmd/server/main.go            # Dual HTTP + gRPC server with graceful SIGTERM drain
├── cmd/loadgen/main.go           # Concurrent gRPC throughput & latency benchmark tool
├── internal/
│   ├── config/                   # 12-factor environment configuration
│   ├── model/                    # Strict event & batch validation
│   ├── ingest/                   # Bounded worker-pool pipeline & backpressure tests
│   ├── stream/                   # Redis Streams + crash-safe group-commit WAL broker
│   ├── storage/                  # PostgreSQL pgx CopyFrom + local JSONL ring buffer
│   ├── server/                   # HTTP/JSON, HTTP/2 gRPC server & E2E tests
│   └── telemetry/                # Prometheus registry & OpenTelemetry tracer setup
├── proto/telemetry.proto         # Canonical gRPC/Protobuf contract
├── migrations/001_init.sql       # PostgreSQL schema & indexes
├── loadtest/k6.js                # Grafana k6 HTTP surge benchmark
├── deploy/terraform/             # AWS ECS Fargate Terraform module
├── deploy/helm/netpulse/         # Kubernetes Deployment, Service & HPA chart
├── Dockerfile                    # Multi-stage non-root production container
├── docker-compose.yml            # Full local Postgres + Redis + Prometheus stack
└── .github/workflows/ci.yml      # Race-enabled tests + Postgres/Redis CI + Docker build
```
