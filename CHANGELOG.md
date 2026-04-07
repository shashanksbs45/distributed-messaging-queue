# Changelog

All notable changes to this project are documented here.

**Format**: one entry per completed requirement.md sub-task, written when the task passes `make pre-pr`.
Each entry records what was built, any notable design decision made, and the date completed.

Categories: `Added` · `Changed` · `Fixed` · `Removed`

---

## [Unreleased]

> Tasks completed but not yet part of a tagged release.
> Move entries here as you finish them, then promote to a versioned section on milestone releases.

### Added — Epic 1 (Core Infrastructure) — 2026-04-08

- **Task 1.1** Project scaffold: Go module, `cmd/`, `internal/`, `api/` directory layout, `go.mod`, `.golangci.yml`, Makefile with full target set.
- **Task 1.2** Metadata Service queue registry: PostgreSQL schema (`queues`, `broker_nodes`, `partition_assignments`, `consumer_group_offsets`) with two migrations; `QueueStore`, `BrokerStore`, `PartitionStore`, `OffsetStore` backed by pgx; round-robin broker assignment (`internal/metadata/assignment`); background healthcheck that marks stale brokers unhealthy and promotes replicas to primary (`internal/metadata/healthcheck`); internal HTTP handlers for queue CRUD, heartbeat, routing lookup, and consumer-group offset commit/fetch; fully wired `cmd/metadata/main.go` with graceful shutdown.
- **Task 1.3** Broker append-only log: segment files with sparse offset index, `PartitionLog` with append/read/rotation, TTL-based segment cleanup, `sync`/`async` fsync modes; broker HTTP handlers for append, read, and replicate; heartbeat client; fully wired `cmd/broker/main.go`.

**Design decision**: `broker_nodes.id` uses the operator-assigned TEXT id (e.g. "broker-0") rather than a DB-generated UUID so that K8s StatefulSet pod names map directly to broker identities without a secondary lookup.

### Added — Epic 2 (Frontend Service) — 2026-04-08

- **Task 2.1** Producer API: `POST /api/v1/queues/{name}/messages` on the Frontend Service. Routing cache with configurable TTL fetches partition→broker addresses from the Metadata Service and serves subsequent requests from memory. Partition selection uses FNV-32a hash of the message key for consistent routing (same key → same partition), falling back to random selection when no key is supplied. The broker `Append` client forwards the request and invalidates the routing cache on broker errors to force a fresh lookup on retry.

---

## Design & Infrastructure — 2026-03-30

### Added
- Architecture document (`architecture.md`): three-tier system design covering Frontend, Metadata Service, and Broker Cluster with ASCII diagrams, producer/consumer data flow, two replication models, Kubernetes deployment topology, and trade-offs
- Requirements document (`requirement.md`): 35 functional requirements, 16 non-functional requirements, 8 technical requirements, and a 6-epic task breakdown
- Environment variable reference (`.env.example`): all configuration variables for Frontend, Metadata Service, Broker, and PostgreSQL with defaults and K8s notes
- Makefile with full target set: `build`, `lint`, `test`, `test-race`, `test-cover`, `image`, `pre-pr`, `migrate-*`, `helm-*`, `clean`, `tidy`, `help`
- Linter config (`.golangci.yml`): golangci-lint v2 with `errcheck`, `govet`, `staticcheck`, `goimports`, `revive`, `gosec`, `unparam`, `unused`, `wrapcheck`, `gocognit`
- `CLAUDE.md`: full project context, design decisions, API reference, commands, and coding conventions for Claude Code sessions

**Design decision**: Brokers use a Kubernetes StatefulSet (not Deployment) to guarantee stable pod DNS names needed for replication addressing.
**Design decision**: Two replication models supported (`primary-secondary` and `cluster`) — selectable via `REPLICATION_MODEL` env var — to make the trade-offs learnable through code.

---

## Upcoming Tasks (pending implementation)

> Remove each entry from this section and move it to [Unreleased] → Added when done.

### Epic 1 — Core Infrastructure

- [x] **Task 1.1** — Project scaffold: Go module, `cmd/`, `internal/`, `api/` directory structure, `go.mod`
- [x] **Task 1.2** — Metadata Service queue registry: PostgreSQL schema (`queues`, `broker_nodes`, `partition_assignments`), CRUD operations, in-memory cache, internal routing API
- [x] **Task 1.3** — Broker append-only log: segment files, sparse offset index, write/read by offset range, segment rotation, TTL cleanup

### Epic 2 — Frontend Service

- [x] **Task 2.1** — Producer API: `POST /api/v1/queues/{name}/messages`, broker resolution via Metadata Service, message forwarding
- [ ] **Task 2.2** — Consumer API: `GET /api/v1/queues/{name}/messages` with long-poll, `POST /api/v1/queues/{name}/ack` offset commit
- [ ] **Task 2.3** — Queue management API: create, list, delete queue endpoints

### Epic 3 — Replication

- [ ] **Task 3.1** — Primary-secondary replication: fan-out from primary to replicas, quorum ACK before responding to frontend
- [ ] **Task 3.2** — Cluster-of-independent-hosts replication: per-partition leader lease, no global coordinator
- [ ] **Task 3.3** — Replica catch-up: lagging replica requests messages from last known offset on reconnect

### Epic 4 — Consumer Groups & Offset Management

- [ ] **Task 4.1** — Consumer group offset tracking: persist and serve offsets from Metadata Service DB, commit/fetch endpoints
- [ ] **Task 4.2** — Visibility timeout and redelivery: track in-flight messages, re-enqueue on timeout expiry *(optional for MVP)*
- [ ] **Task 4.3** — Dead Letter Queue: route messages exceeding max delivery attempts to configured DLQ *(low priority)*

### Epic 5 — Observability & Reliability

- [ ] **Task 5.1** — Health checks: `/health` on all three services with dependency status
- [ ] **Task 5.2** — Consumer lag API: `latest_offset - consumer_offset` per queue per consumer group
- [ ] **Task 5.3** — Structured logging: JSON logs with `queue`, `broker_id`, `offset`, `consumer_group` fields across all services

### Epic 6 — Testing & Documentation

- [ ] **Task 6.1** — Unit tests: log append/read, offset tracking, routing logic, replication quorum
- [ ] **Task 6.2** — Integration tests: publish 100 messages, consume with two groups, verify offsets, simulate broker failure
- [ ] **Task 6.3** — OpenAPI spec: `api/openapi.yaml` for all Frontend Service endpoints *(low priority)*

---

## How to update this file

When a task is done and `make pre-pr` passes:

1. Check the task off in **Upcoming Tasks** and move it to **[Unreleased] → Added** (or Changed/Fixed as appropriate)
2. Write one or two sentences: what was implemented and any non-obvious design decision made
3. Date the entry
4. Update `requirement.md` to mark the task complete
5. Update `claude/CLAUDE.md` project status if the overall milestone changes
