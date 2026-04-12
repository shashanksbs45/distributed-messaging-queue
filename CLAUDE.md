# CLAUDE.md

This file provides guidance to Claude Code when working in this repository.

## Project Status

Design phase complete. No application code has been written yet. The following documents define the system:

- `requirement.md` — functional, non-functional, and technical requirements with task breakdown
- `architecture.md` — system design, component descriptions, data flow, replication models, API surface, K8s deployment topology
- `.env.example` — environment variable reference for all three services

## Project Overview

A distributed messaging queue system built for learning systems design. Three service tiers:

| Service | Role | Port |
|---------|------|------|
| **Frontend Service** | Stateless HTTP API for producers and consumers | 8080 |
| **Metadata Service** | Queue registry, broker routing, consumer offsets | 8090 |
| **Broker Node** | Append-only message log, replication | 8081–808N |

Producers and consumers talk only to the Frontend. The Frontend resolves broker addresses from the Metadata Service at request time. Brokers store messages in append-only log files segmented by offset.

## Tech Stack

- **Language**: Go 1.24+
- **HTTP framework**: Gin
- **Metadata storage**: PostgreSQL (queue registry, partition assignments, consumer offsets)
- **Message storage**: Append-only log files per partition (segment + sparse index)
- **Container runtime**: Podman (`Containerfile`, multi-stage builds)
- **Orchestration**: Kubernetes
- **Deployment packaging**: Helm 3 chart at `deployments/helm/dmq/`
- **Local dev**: `podman play kube` or `podman-compose`
- **API docs**: OpenAPI 3.0 at `api/openapi.yaml`

## Intended Directory Structure

```
cmd/
  frontend/main.go
  metadata/main.go
  broker/main.go
internal/
  frontend/handler/         ← HTTP handlers (queue, produce, consume)
  metadata/handler/         ← Internal API handlers
  metadata/storage/postgres/← Queue registry, offsets (+ migrations/)
  metadata/assignment/      ← Broker assignment logic
  metadata/healthcheck/     ← Heartbeat tracking, leader election
  broker/log/               ← Append-only log (segment, index, writer, reader)
  broker/replication/       ← Primary-secondary and cluster replication
  broker/handler/           ← Internal HTTP handlers
  models/                   ← Shared structs (Message, Queue, Partition, etc.)
  config/                   ← Env var parsing
  logging/                  ← Structured JSON logger
api/
  openapi.yaml
deployments/
  podman/
    Containerfile.frontend
    Containerfile.metadata
    Containerfile.broker
  helm/dmq/
    Chart.yaml
    values.yaml
    templates/
scripts/
  db-setup.sh
Makefile
.env.example
```

## Key Design Decisions

**Metadata Service is separate from the Frontend** — keeps the Frontend stateless and horizontally scalable. All cluster topology changes (broker failures, rebalancing) are managed in one place without redeploying the Frontend.

**Brokers use append-only logs, not a database** — O(1) writes, sequential reads, natural offset-based consumption. This is the data structure used by Kafka and Pulsar.

**Two replication models are implemented** — primary-secondary (simpler, stronger consistency) and cluster-of-independent-hosts (better partition isolation). Both are selectable via `REPLICATION_MODEL` env var.

**Brokers are a Kubernetes StatefulSet** — stable pod DNS names (`broker-0.dmq-broker-headless...`) are required for replication addressing. A Deployment would break this on reschedule.

**Message ordering** — guaranteed within a single partition (FIFO via monotonic offsets). Cross-partition ordering is explicitly not guaranteed. Use a single partition or a message key (hashed to a partition) when ordering matters.

## Commands (once implemented)

```bash
make help             # list all targets

# Development
make build            # compile all three binaries → bin/
make build-frontend   # individual binary builds
make build-metadata
make build-broker

make lint             # golangci-lint run ./...
make lint-fix         # auto-fix fixable lint issues

make test             # go test ./...
make test-race        # with race detector
make test-cover       # generate coverage.out

# Container images (Podman)
make image            # build all three images (VERSION=dev by default)
make image-frontend   # individual image builds
make image-metadata
make image-broker
make push             # push all images to REGISTRY

# Pre-PR gate (run before opening a pull request)
make pre-pr           # lint → test-race → build → image

# Database migrations
make migrate-up       # apply pending migrations
make migrate-down     # rollback last migration
make migrate-status   # show current migration version

# Kubernetes / Helm
make helm-install     # install into dmq namespace
make helm-upgrade     # upgrade with new image tag
make helm-uninstall   # remove release
make helm-render      # dry-run render chart to stdout

# Utility
make tidy             # go mod tidy
make clean            # remove bin/ and coverage.out
```

## Environment Variables

See `.env.example` for the full reference. Key variables:

| Variable | Service | Description |
|----------|---------|-------------|
| `FRONTEND_ADDR` | Frontend | Listen address |
| `METADATA_SERVICE_ADDR` | Frontend, Broker | Metadata Service URL |
| `METADATA_ADDR` | Metadata | Listen address |
| `DB_DSN` | Metadata | PostgreSQL connection string |
| `REPLICATION_MODEL` | Metadata | `primary-secondary` or `cluster` |
| `BROKER_ID` | Broker | Stable ID (matches pod name in K8s) |
| `BROKER_ADDR` | Broker | Listen address |
| `DATA_DIR` | Broker | Log file storage directory |
| `LOG_SYNC_MODE` | Broker | `sync` (durable) or `async` (faster) |

## API Quick Reference

### Frontend Service (`/api/v1`)

| Method | Path | Description |
|--------|------|-------------|
| POST | `/queues` | Create a queue |
| GET | `/queues` | List queues |
| DELETE | `/queues/{name}` | Delete a queue |
| POST | `/queues/{name}/messages` | Publish a message |
| GET | `/queues/{name}/messages` | Pull messages (params: `group`, `max`, `wait`) |
| POST | `/queues/{name}/ack` | Commit consumer group offset |
| POST | `/queues/{name}/nack` | Negative-ack (triggers redelivery) |
| GET | `/health` | Health check |

### Metadata Service Internal (`/internal/v1`)

| Method | Path | Description |
|--------|------|-------------|
| GET | `/queues/{name}/routing` | Broker addresses for all partitions |
| GET | `/offsets/{queue}/{group}` | Consumer group committed offset |
| POST | `/offsets/{queue}/{group}` | Commit a new offset |
| POST | `/heartbeat` | Broker heartbeat |

## Documentation Upkeep

Update docs at the end of any session where a major milestone is reached — a full epic shipped, a new service wired up, a design decision changed. Specifically:

- `requirement.md` — mark completed epics/tasks, update estimates if they changed
- `architecture.md` — reflect any structural changes (new components, changed data flow, revised trade-offs)
- `claude/CLAUDE.md` — update project status, commands, and API reference to match what is actually built

Do this proactively without being asked.

## Coding Conventions

- Use comments to explain non-obvious logic, especially in replication and log I/O code
- All packages under `internal/` — nothing exported from broker, metadata, or frontend packages except through their `handler` layer
- Interfaces defined alongside the code that uses them (not in a separate `interfaces.go`)
- Structured JSON logging throughout using the shared `internal/logging` package
- Configuration parsed once at startup in `internal/config`; pass config structs down, not raw env reads
