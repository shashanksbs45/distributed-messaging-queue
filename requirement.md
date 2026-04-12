# Requirements Document: Distributed Messaging Queue

## 1. Project Overview

### 1.1 Purpose
Implement a distributed messaging queue system that enables reliable, asynchronous communication between producers and consumers across distributed services. The system decouples message senders from receivers, providing durability, replication, and ordered delivery guarantees.

### 1.2 Scope
The system consists of three primary tiers: a **Frontend Service** that exposes the producer and consumer APIs, a **Metadata Service** that maintains the mapping of queues to broker nodes, and a **Backend Broker Cluster** that stores and replicates messages. This MVP focuses on correctness and core functionality over operational scale.

### 1.3 Learning Objectives
- Understand how message routing works through a metadata-aware frontend
- Implement and compare two replication models: primary-secondary and cluster-of-independent-hosts
- Design append-only message storage with offset-based consumption
- Handle at-least-once delivery semantics with consumer acknowledgment

---

## 2. Functional Requirements

### 2.1 Queue Management

- **FR-001**: The system SHALL allow clients to create a named queue with configurable properties (retention TTL, partition count, replication factor)
- **FR-002**: The system SHALL allow clients to list all existing queues and their metadata
- **FR-003**: The system SHALL allow clients to delete a queue and all its messages
- **FR-004**: Queue names SHALL be unique within the system
- **FR-005**: Queue creation SHALL trigger broker assignment via the Metadata Service

### 2.2 Message Production

- **FR-006**: Producers SHALL be able to publish a message to a named queue via the Frontend Service
- **FR-007**: The Frontend Service SHALL consult the Metadata Service to resolve which broker node owns the target queue partition
- **FR-008**: Messages SHALL be forwarded from the Frontend Service to the owning broker node
- **FR-009**: The broker SHALL write the message to its append-only log before acknowledging the producer
- **FR-010**: The system SHALL return a message ID and offset upon successful publish
- **FR-011**: Messages SHALL support arbitrary byte payloads with an optional content-type header
- **FR-012**: Messages SHALL support producer-supplied attributes (key-value pairs) for routing and filtering

### 2.3 Message Consumption

- **FR-013**: Consumers SHALL be able to pull one or more messages from a named queue by specifying a consumer group ID
- **FR-014**: The system SHALL track per-consumer-group offsets so that each group independently progresses through the queue
- **FR-015**: Consumers SHALL acknowledge messages after processing; unacknowledged messages SHALL become visible again after a configurable visibility timeout
- **FR-016**: Consumers SHALL be able to explicitly reset their offset to re-process messages
- **FR-017**: The system SHALL support long-polling: if no messages are available, the server SHALL wait up to a configurable duration before returning an empty response
- **FR-018**: Consumed messages SHALL NOT be deleted until they exceed the queue's retention TTL (log-based model)

### 2.4 Metadata Service

- **FR-019**: The Metadata Service SHALL maintain a registry of all queues and their assigned broker nodes (primary + replicas)
- **FR-020**: The Metadata Service SHALL expose an internal API for the Frontend Service to query queue-to-broker mappings
- **FR-021**: The Metadata Service SHALL detect broker node failures and update routing tables accordingly
- **FR-022**: On queue creation, the Metadata Service SHALL assign brokers using a load-balancing strategy (round-robin or least-loaded)
- **FR-023**: The Metadata Service SHALL persist its state to a durable store (PostgreSQL) to survive restarts

### 2.5 Replication and Durability

- **FR-024**: The system SHALL support a **primary-secondary replication model**: the primary broker accepts writes and fans out to secondary replicas synchronously or asynchronously
- **FR-025**: The system SHALL support a **cluster-of-independent-hosts model**: each partition is independently replicated across a set of broker nodes without a global primary
- **FR-026**: A write SHALL be considered durable once acknowledged by a configurable quorum of replicas (default: majority)
- **FR-027**: On primary broker failure, the Metadata Service SHALL promote a replica to primary and update routing
- **FR-028**: Replicas SHALL catch up to the primary log on reconnect using offset-based log replication

### 2.6 Dead Letter Queue (DLQ)

- **FR-029**: Each queue SHALL optionally have an associated Dead Letter Queue
- **FR-030**: Messages that exceed the maximum delivery attempt count SHALL be moved to the DLQ automatically
- **FR-031**: DLQ messages SHALL be consumable independently for inspection and reprocessing

### 2.7 Error Handling

- **FR-032**: The system SHALL return HTTP 404 when a queue does not exist
- **FR-033**: The system SHALL return HTTP 503 when no healthy broker is available for a queue
- **FR-034**: The system SHALL return HTTP 409 on duplicate queue creation attempts
- **FR-035**: All errors SHALL include a machine-readable error code and human-readable description

---

## 3. Non-Functional Requirements

### 3.1 Performance

- **NFR-001**: The end-to-end publish latency (producer → broker ack) SHALL be under 50ms for single-broker writes
- **NFR-002**: Consumer pull latency SHALL be under 20ms when messages are available in the broker log
- **NFR-003**: The system SHALL support at least 5,000 messages/second throughput in a single-node MVP deployment
- **NFR-004**: Metadata Service lookups SHALL complete in under 5ms (served from in-memory cache)

### 3.2 Scalability

- **NFR-005**: The broker cluster SHALL be horizontally scalable by adding nodes; the Metadata Service SHALL redistribute partitions
- **NFR-006**: Queue partitioning SHALL allow parallel consumption by multiple consumer instances
- **NFR-007**: The Frontend Service SHALL be stateless and horizontally scalable behind a load balancer

### 3.3 Reliability

- **NFR-008**: The system SHALL provide at-least-once delivery; messages SHALL NOT be permanently lost as long as one replica is available
- **NFR-009**: Consumer group offsets SHALL be persisted durably; a consumer restart SHALL resume from its last committed offset
- **NFR-010**: Broker node failure SHALL not result in message loss if the replication factor is ≥ 2

### 3.4 Consistency

- **NFR-011**: Within a single partition, message order SHALL be preserved (FIFO per partition)
- **NFR-012**: Metadata updates (broker assignments, offset commits) SHALL be immediately consistent within the Metadata Service
- **NFR-013**: Cross-partition ordering is explicitly NOT guaranteed in this MVP

### 3.5 Observability

- **NFR-014**: The system SHALL expose a `/health` endpoint on all services
- **NFR-015**: The system SHALL log all publish, consume, and routing events at INFO level
- **NFR-016**: Consumer lag (current offset vs. latest offset) SHALL be queryable via the Metadata Service API

---

## 4. Technical Requirements

### 4.1 Storage

- **TR-001**: Broker nodes SHALL store messages as an append-only log segmented by offset range
- **TR-002**: Each log segment SHALL be bounded in size (default 64MB); old segments SHALL be deleted after TTL expiry
- **TR-003**: Consumer group offsets SHALL be stored in the Metadata Service's PostgreSQL database
- **TR-004**: Broker log files SHALL be fsync'd before acknowledging writes (configurable: sync / async)

### 4.2 Networking

- **TR-005**: All external APIs SHALL be HTTP/1.1 REST with JSON payloads
- **TR-006**: Internal broker-to-broker replication SHALL use a simple TCP streaming protocol or HTTP/2
- **TR-007**: The Frontend Service SHALL discover broker addresses from the Metadata Service at request time (no hardcoded broker addresses)

### 4.3 Configuration

- **TR-008**: All services SHALL be configurable via environment variables with sensible defaults
- **TR-009**: Required environment variables: `METADATA_SERVICE_ADDR`, `BROKER_ID`, `BROKER_ADDR`, `DATA_DIR`, `DB_DSN`
- **TR-010**: Replication model (primary-secondary vs. cluster) SHALL be selectable via configuration

### 4.4 Infrastructure

- **TR-011**: Each service SHALL be packaged as an OCI-compliant container image built with Podman using a `Containerfile` (multi-stage build: builder → distroless/alpine)
- **TR-012**: The system SHALL be deployable to Kubernetes via a Helm chart (`deployments/helm/dmq/`) that provisions: 1 Frontend Deployment, 1 Metadata Service Deployment, 1 PostgreSQL StatefulSet, and a 3-node Broker StatefulSet
- **TR-013**: Broker nodes SHALL be managed as a Kubernetes StatefulSet to guarantee stable network identities (e.g. `broker-0`, `broker-1`, `broker-2`) required for replication addressing
- **TR-014**: The Frontend Service SHALL be exposed via a Kubernetes Service of type `LoadBalancer` (or `ClusterIP` + Ingress); all other services SHALL use `ClusterIP`
- **TR-015**: Broker log storage SHALL be backed by Kubernetes `PersistentVolumeClaims` (one per broker pod, via `volumeClaimTemplates` in the StatefulSet)
- **TR-016**: Non-sensitive configuration SHALL be stored in Kubernetes `ConfigMaps`; database credentials SHALL be stored in Kubernetes `Secrets`
- **TR-017**: A `Makefile` SHALL provide targets for: `build`, `push`, `helm-install`, `helm-upgrade`, `helm-uninstall`, `test`, `migrate`
- **TR-018**: For local development, Podman's `podman play kube` or `podman-compose` SHALL be usable as a lightweight alternative to a full Kubernetes cluster

---

## 5. Task Breakdown

### Epic 1: Core Infrastructure

#### Task 1.1: Project Scaffold
**Priority**: High
**Description**: Initialize Go module, directory structure (`cmd/`, `internal/`, `api/`), Dockerfile, docker-compose, and Makefile.

#### Task 1.2: Metadata Service — Queue Registry
**Priority**: High
**Description**: Implement queue CRUD operations backed by PostgreSQL. Includes DB schema, migrations, and in-memory cache for hot-path lookups.
- Schema: `queues` table, `broker_nodes` table, `partition_assignments` table
- Internal HTTP API for frontend to query queue → broker mapping

#### Task 1.3: Broker Node — Append-Only Log
**Priority**: High
**Description**: Implement the core message log on a broker node.
- Segment-based file storage with offset indexing
- Write (append) and Read (by offset range) operations
- Segment rotation and TTL-based cleanup

### Epic 2: Frontend Service

#### Task 2.1: Producer API
**Priority**: High
**Description**: HTTP endpoint to accept a message, resolve its broker via the Metadata Service, and forward the write.
- `POST /api/v1/queues/{name}/messages`
- Routing logic: `Frontend → Metadata → Broker`

#### Task 2.2: Consumer API
**Priority**: High
**Description**: HTTP endpoints to pull messages and commit offsets.
- `GET /api/v1/queues/{name}/messages?group=X&max=N&wait=30s`
- `POST /api/v1/queues/{name}/ack` — commit offset for a consumer group

#### Task 2.3: Queue Management API
**Priority**: Medium
**Description**: CRUD endpoints for queue lifecycle.
- `POST /api/v1/queues` — create queue
- `GET /api/v1/queues` — list queues
- `DELETE /api/v1/queues/{name}` — delete queue

### Epic 3: Replication

#### Task 3.1: Primary-Secondary Replication
**Priority**: High
**Description**: After writing to the primary broker, fan-out the message to all replica brokers synchronously. Primary waits for quorum ACK before responding to the frontend.

#### Task 3.2: Cluster-of-Independent-Hosts Replication
**Priority**: Medium
**Description**: Partition-level independent replication where each partition has its own leader elected via a simple leader lease. No global coordinator required.

#### Task 3.3: Replica Catch-Up
**Priority**: Medium
**Description**: On reconnect, a lagging replica requests all messages from its last known offset from the current primary and replays them.

### Epic 4: Consumer Groups and Offset Management

#### Task 4.1: Consumer Group Offset Tracking
**Priority**: High
**Description**: Store and retrieve consumer group offsets in the Metadata Service database. Expose commit and fetch offset endpoints.

#### Task 4.2: Visibility Timeout and Redelivery
**Priority**: Medium
**Description**: Track in-flight messages per consumer group. Re-enqueue messages whose visibility timeout expires without an ACK.

#### Task 4.3: Dead Letter Queue
**Priority**: Low
**Description**: After N failed delivery attempts, route the message to the queue's configured DLQ.

### Epic 5: Observability and Reliability

#### Task 5.1: Health Checks
**Priority**: Medium
**Description**: `/health` endpoints on all three services with dependency status (DB connectivity, broker reachability).

#### Task 5.2: Consumer Lag API
**Priority**: Medium
**Description**: Metadata Service endpoint that returns `latest_offset - consumer_offset` per queue per consumer group.

#### Task 5.3: Structured Logging
**Priority**: Medium
**Description**: Add structured JSON logging throughout all services with `queue`, `broker_id`, `offset`, and `consumer_group` fields.

### Epic 6: Testing and Documentation

#### Task 6.1: Unit Tests
**Priority**: High
**Description**: Tests for log append/read, offset tracking, routing logic, and replication quorum logic.

#### Task 6.1a: Fuzz Tests
**Priority**: Low
**Description**: Fuzz `DecodeRecord` in `internal/broker/log` — it parses untrusted bytes off disk and is the right entry point for corpus-based fuzzing. Add `FuzzDecodeRecord(f *testing.F)` to `record_test.go` with seed corpus entries covering valid records, truncated input, and bit-flipped CRC. Run with `go test -fuzz=FuzzDecodeRecord ./internal/broker/log/...`.

#### Task 6.2: Integration Tests
**Priority**: Medium
**Description**: End-to-end tests using docker-compose: publish 100 messages, consume with two groups, verify offsets, simulate broker failure and verify redelivery.

#### Task 6.3: OpenAPI Specification
**Priority**: Low
**Description**: `api/openapi.yaml` covering all Frontend Service endpoints with request/response schemas.

---

**Estimated Scope**: ~8–10 weeks for a solo developer covering all epics
**MVP Minimum**: Epics 1–4 (Task 4.2 optional) — functional publish/consume/replicate loop
