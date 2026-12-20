# NetPulse — Reliable High-Throughput Event & Telemetry Ingestion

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
