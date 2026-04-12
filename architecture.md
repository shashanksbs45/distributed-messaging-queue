# Architecture Document: Distributed Messaging Queue

## 1. System Overview

A distributed messaging queue that decouples producers from consumers through a three-tier architecture. The Frontend Service acts as the entry point, the Metadata Service is the brain that knows where everything lives, and the Broker Cluster is where messages are actually stored.

```
                        ┌─────────────────────────────────────────────────────┐
                        │                  CLIENTS                            │
                        │   Producer App          Consumer App                │
                        └──────────┬──────────────────┬───────────────────────┘
                                   │ HTTP REST         │ HTTP REST
                                   ▼                   ▼
                        ┌──────────────────────────────────────┐
                        │           FRONTEND SERVICE           │
                        │   (stateless, horizontally scalable) │
                        │                                      │
                        │  POST /queues/{name}/messages        │
                        │  GET  /queues/{name}/messages        │
                        │  POST /queues/{name}/ack             │
                        │  POST /queues  (create/delete)       │
                        └──────────────┬───────────────────────┘
                                       │ Internal HTTP
                            ┌──────────▼──────────┐
                            │   METADATA SERVICE   │
                            │                     │
                            │  queue → broker map  │
                            │  consumer offsets    │
                            │  cluster topology    │
                            │  broker health       │
                            └──────────┬───────────┘
                                       │ (backed by PostgreSQL)
                            ┌──────────▼───────────────────────────────┐
                            │            BROKER CLUSTER                │
                            │                                          │
                            │  ┌─────────────┐  ┌─────────────┐       │
                            │  │  Broker-1   │  │  Broker-2   │  ...  │
                            │  │  (Primary)  │◄─►  (Replica)  │       │
                            │  │             │  │             │       │
                            │  │  queue-A    │  │  queue-A    │       │
                            │  │  partition0 │  │  partition0 │       │
                            │  │  [log file] │  │  [log file] │       │
                            │  └─────────────┘  └─────────────┘       │
                            └──────────────────────────────────────────┘
```

---

## 2. Components

### 2.1 Frontend Service

**Role**: Single entry point for all producer and consumer traffic. It is completely stateless.

**Responsibilities**:
- Validate incoming requests (auth, schema)
- Consult the Metadata Service to resolve which broker node owns a given queue partition
- Proxy the publish request directly to the owning broker's HTTP endpoint
- Proxy the consume request to the broker and return messages to the client
- Return errors if the queue doesn't exist or no broker is healthy

**Stateless design**: The Frontend Service holds no queue state. Every request resolves the broker address from the Metadata Service (cached locally for a short TTL to avoid hot-pathing the metadata service). This allows multiple Frontend Service instances behind a load balancer.

**Key interactions**:
```
Producer  →  Frontend  →  Metadata (lookup broker)  →  Broker (write)
Consumer  →  Frontend  →  Metadata (lookup broker + offset)  →  Broker (read)
```

### 2.2 Metadata Service

**Role**: The authoritative source of truth for cluster topology and consumer state.

**Responsibilities**:
- Store the queue registry: queue name → partition count, replication factor, TTL, DLQ config
- Store the partition assignment map: (queue, partition) → (primary broker ID, replica broker IDs)
- Track broker health via periodic heartbeats from broker nodes
- Store and serve consumer group offsets (commit + fetch)
- Elect a new primary when the current primary misses heartbeats
- Expose an internal HTTP API consumed by the Frontend Service

**Storage**: PostgreSQL for durability. An in-memory cache (populated at startup and invalidated on writes) handles hot-path reads (queue lookups, offset fetches).

**Schema overview**:
```
queues (id, name, partition_count, replication_factor, retention_ttl_seconds, dlq_name, created_at)
broker_nodes (id, address, last_heartbeat_at, status)
partition_assignments (queue_id, partition_index, primary_broker_id, replica_broker_ids[], updated_at)
consumer_group_offsets (queue_id, partition_index, consumer_group, committed_offset, updated_at)
```

### 2.3 Broker Node

**Role**: Stores messages for assigned queue partitions and serves reads.

**Responsibilities**:
- Accept write requests from the Frontend Service (after routing by metadata)
- Append messages to the partition's log file
- Serve read requests (by offset range) to the Frontend Service
- Replicate writes to replica brokers (primary-secondary model) or accept replicated writes (replica role)
- Send periodic heartbeats to the Metadata Service
- Clean up log segments that have exceeded the queue's retention TTL

**Local storage** (per partition):
```
data/
  {queue_name}/
    partition_{N}/
      segment_000000000000.log     ← append-only message records
      segment_000000000000.index   ← sparse offset → byte offset index
      segment_000000065536.log     ← next segment after rotation
      segment_000000065536.index
```

Each log record format:
```
[4 bytes: magic + version] [8 bytes: offset] [4 bytes: payload length] [N bytes: payload] [4 bytes: CRC32]
```

---

## 3. Data Flow

### 3.1 Producer Write Path

```
1. Producer sends: POST /api/v1/queues/orders/messages  {payload: "..."}

2. Frontend Service:
   a. Extracts queue name ("orders")
   b. Optionally hashes message key to select partition (default: round-robin)
   c. Calls Metadata Service: GET /internal/v1/queues/orders/partitions/0/broker
   d. Metadata returns: { primary: "broker-1:8080", replicas: ["broker-2:8081"] }
   e. Forwards write: POST broker-1:8080/internal/v1/partitions/orders/0/messages

3. Broker-1 (primary):
   a. Appends message to local log for (orders, partition 0)
   b. Assigns monotonically increasing offset
   c. Replicates to broker-2: POST broker-2:8081/internal/v1/partitions/orders/0/replicate
   d. Waits for quorum ACK (majority of replicas)
   e. Returns: { offset: 42, message_id: "uuid" }

4. Frontend returns 201 to producer: { offset: 42, message_id: "uuid" }
```

### 3.2 Consumer Read Path

```
1. Consumer sends: GET /api/v1/queues/orders/messages?group=payments-svc&max=10&wait=5s

2. Frontend Service:
   a. Calls Metadata Service for the committed offset of group "payments-svc" on queue "orders"
   b. Metadata returns: { committed_offset: 35 }
   c. Calls Metadata Service to resolve broker for (orders, partition 0)
   d. Forwards read: GET broker-1:8080/internal/v1/partitions/orders/0/messages?from_offset=35&max=10

3. Broker-1:
   a. Reads messages [35..44] from the log file (using index for fast seek)
   b. Returns message batch

4. Frontend returns 200 to consumer with messages [35..44]

5. Consumer processes messages, then:
   POST /api/v1/queues/orders/ack  { group: "payments-svc", offset: 44 }

6. Frontend calls Metadata Service to commit offset 44 for group "payments-svc"
```

---

## 4. Replication Models

The system supports two replication models, selectable per deployment via configuration.

### 4.1 Primary-Secondary Model

```
                    Frontend
                       │ write
                       ▼
                   [Primary]  ──── replicate ────► [Secondary-1]
                                                        │
                                   replicate ────► [Secondary-2]
                                                        │
                   Primary waits for ACK from majority (2/3)
                   before confirming write to Frontend
```

**Leader election**: The Metadata Service acts as coordinator. When a primary misses N consecutive heartbeats, the Metadata Service selects the replica with the highest offset as the new primary and updates the partition assignment.

**Consistency guarantee**: Synchronous replication to a majority quorum before ACK. Writes are not lost as long as a majority of replicas remain alive.

**Trade-off**: Higher write latency (waits for replica ACK) vs. stronger durability.

### 4.2 Cluster of Independent Hosts

```
   Queue "orders", 3 partitions, each independently replicated:

   Partition 0 → Broker-1 (leader), Broker-4 (follower)
   Partition 1 → Broker-2 (leader), Broker-5 (follower)
   Partition 2 → Broker-3 (leader), Broker-6 (follower)
```

Each partition has its own independent leader elected via a lease mechanism (the Metadata Service grants a time-bounded lease to a broker for a partition). No global coordinator is needed for writes — the partition leader processes writes autonomously.

**Trade-off**: Better write throughput and isolation between partitions. Failure of one partition's leader only affects that partition. More complex metadata management.

---

## 5. Metadata Service Design

### 5.1 Queue Assignment Strategy

When a queue is created with `partition_count=3` and `replication_factor=2`, the Metadata Service:
1. Sorts available broker nodes by current partition load (ascending)
2. Assigns primary and replicas using a rack-aware round-robin to spread replicas across nodes
3. Persists the assignment to PostgreSQL
4. Notifies assigned brokers to initialize their local partition log directories

### 5.2 Broker Health Detection

Each broker sends a heartbeat every 5 seconds:
```
POST /internal/v1/heartbeat  { broker_id: "broker-1", partitions: ["orders/0", "events/1"] }
```

The Metadata Service marks a broker as unhealthy after 3 missed heartbeats (15 seconds). It then triggers leader election for all primary partitions owned by the failed broker.

### 5.3 Internal API

| Method | Path | Description |
|--------|------|-------------|
| GET | `/internal/v1/queues/{name}/routing` | Returns primary + replica broker addresses for all partitions |
| GET | `/internal/v1/offsets/{queue}/{group}` | Returns committed offset for a consumer group |
| POST | `/internal/v1/offsets/{queue}/{group}` | Commits a new offset for a consumer group |
| POST | `/internal/v1/heartbeat` | Broker heartbeat registration |
| POST | `/internal/v1/queues` | Register a new queue (called by Frontend on queue creation) |

---

## 6. Frontend Service API

All endpoints are under the base path `/api/v1`.

### Queue Management

| Method | Path | Description |
|--------|------|-------------|
| POST | `/queues` | Create a new queue |
| GET | `/queues` | List all queues |
| GET | `/queues/{name}` | Get queue metadata |
| DELETE | `/queues/{name}` | Delete a queue and all its messages |

**Create queue request**:
```json
{
  "name": "orders",
  "partition_count": 3,
  "replication_factor": 2,
  "retention_ttl_seconds": 86400,
  "dlq_name": "orders-dlq"
}
```

### Message Production

| Method | Path | Description |
|--------|------|-------------|
| POST | `/queues/{name}/messages` | Publish one message |

**Publish request**:
```json
{
  "payload": "base64-encoded-bytes",
  "key": "optional-routing-key",
  "attributes": { "source": "checkout-service" }
}
```

**Publish response** (201):
```json
{
  "message_id": "uuid",
  "offset": 42,
  "partition": 1,
  "broker": "broker-2"
}
```

### Message Consumption

| Method | Path | Description |
|--------|------|-------------|
| GET | `/queues/{name}/messages` | Pull messages for a consumer group |
| POST | `/queues/{name}/ack` | Commit offset after processing |
| POST | `/queues/{name}/nack` | Negative-ack (triggers redelivery) |

**Pull request query params**:
- `group` (required): consumer group ID
- `partition` (optional): specific partition, defaults to all
- `max` (optional): max messages to return, default 10
- `wait` (optional): long-poll duration, e.g. `5s`, default `0s`

**Pull response** (200):
```json
{
  "messages": [
    {
      "message_id": "uuid",
      "offset": 42,
      "partition": 1,
      "payload": "base64-encoded-bytes",
      "attributes": {},
      "published_at": "2026-03-29T10:00:00Z"
    }
  ],
  "next_offset": 43
}
```

**Health check**:
- `GET /health` — returns 200 with dependency status (metadata service reachability)

---

## 7. Technology Choices

| Concern | Choice | Rationale |
|---------|--------|-----------|
| Language | Go | Consistent with sibling projects; strong concurrency primitives for broker I/O and replication |
| HTTP framework | Gin | Used in distributed-rate-limiter sibling; low overhead, good middleware support |
| Metadata storage | PostgreSQL | Durable, ACID transactions for partition assignments and offset commits |
| Message storage | Append-only log files | Mirrors real systems (Kafka); O(1) writes, efficient sequential reads |
| Log indexing | Sparse offset index in memory | Fast seek without full scan; loaded from index file on broker startup |
| Internal communication | HTTP/1.1 (REST) | Simplicity for MVP; can be upgraded to gRPC for replication in future |
| Container runtime | Podman | Daemonless, rootless OCI runtime; drop-in replacement for Docker CLI; no daemon process required |
| Container build | Podman + Containerfile | Multi-stage builds (builder → alpine); `podman build` produces standard OCI images |
| Container orchestration | Kubernetes | Production-grade scheduling, rolling updates, and self-healing for all three service tiers |
| Kubernetes packaging | Helm 3 | Parameterized chart for the full stack; single `helm install` to bring up the entire system |
| Local dev environment | `podman play kube` | Apply raw Kubernetes manifests locally via Podman without needing a full cluster |
| API documentation | OpenAPI 3.0 (YAML) | Consistent with sibling projects |

---

## 8. Deployment Topology (Kubernetes + Helm)

### 8.1 Kubernetes Resource Map

```
Namespace: dmq

┌─────────────────────────────────────────────────────────────────────┐
│  Deployment: dmq-frontend  (replicas: 2)                            │
│  Container: frontend       image: dmq/frontend:latest               │
│  Service: dmq-frontend     type: LoadBalancer  port: 8080           │
│  HorizontalPodAutoscaler: scale 2-10 on CPU > 70%                   │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│  Deployment: dmq-metadata  (replicas: 1)                            │
│  Container: metadata       image: dmq/metadata:latest               │
│  Service: dmq-metadata     type: ClusterIP     port: 8090           │
│  ConfigMap: dmq-metadata-config  (env vars: DB_DSN, etc.)           │
│  Secret: dmq-postgres-secret     (DB password)                      │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│  StatefulSet: dmq-broker   (replicas: 3)                            │
│  Pods: broker-0, broker-1, broker-2                                 │
│  Container: broker         image: dmq/broker:latest                 │
│  Service: dmq-broker-headless  type: ClusterIP (headless)           │
│    → broker-0.dmq-broker-headless.dmq.svc.cluster.local             │
│    → broker-1.dmq-broker-headless.dmq.svc.cluster.local             │
│    → broker-2.dmq-broker-headless.dmq.svc.cluster.local             │
│  volumeClaimTemplates: broker-data (10Gi RWO per pod)               │
│  PodDisruptionBudget: minAvailable: 2                               │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│  StatefulSet: dmq-postgres (replicas: 1)                            │
│  Service: dmq-postgres     type: ClusterIP     port: 5432           │
│  PersistentVolumeClaim: postgres-data (20Gi RWO)                    │
└─────────────────────────────────────────────────────────────────────┘
```

**Why StatefulSet for brokers?** Each broker needs a stable DNS name so that other brokers and the Metadata Service can address it reliably for replication. A Deployment would assign random pod names on reschedule, breaking replication links. StatefulSet guarantees `broker-0`, `broker-1`, `broker-2` are stable identities with their own persistent volumes.

### 8.2 Helm Chart Structure

```
deployments/helm/dmq/
├── Chart.yaml                    ← chart name, version, appVersion
├── values.yaml                   ← default values (image tags, replica counts, resource limits)
├── values-local.yaml             ← overrides for local podman play kube
├── templates/
│   ├── _helpers.tpl              ← shared label/name helpers
│   ├── NOTES.txt                 ← post-install instructions
│   ├── namespace.yaml
│   ├── frontend/
│   │   ├── deployment.yaml
│   │   ├── service.yaml
│   │   └── hpa.yaml
│   ├── metadata/
│   │   ├── deployment.yaml
│   │   ├── service.yaml
│   │   └── configmap.yaml
│   ├── broker/
│   │   ├── statefulset.yaml
│   │   ├── service-headless.yaml
│   │   └── pdb.yaml
│   └── postgres/
│       ├── statefulset.yaml
│       ├── service.yaml
│       └── secret.yaml
```

### 8.3 Common Helm Operations

```bash
# Install into a local cluster (e.g. kind or minikube)
helm install dmq deployments/helm/dmq --namespace dmq --create-namespace

# Upgrade after image rebuild
helm upgrade dmq deployments/helm/dmq --set broker.image.tag=v1.1.0

# Uninstall
helm uninstall dmq --namespace dmq

# Local dev via Podman (no cluster needed)
podman play kube deployments/helm/dmq/templates/  # after rendering with helm template
```

### 8.4 Container Image Build (Podman)

Each service has its own `Containerfile` (multi-stage):

```dockerfile
# Stage 1: build
FROM golang:1.24-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o /bin/service ./cmd/frontend   # swap per service

# Stage 2: runtime
FROM alpine:3.21
COPY --from=builder /bin/service /bin/service
ENTRYPOINT ["/bin/service"]
```

Build and push:
```bash
podman build -f deployments/podman/Containerfile.frontend -t dmq/frontend:latest .
podman push dmq/frontend:latest <registry>
```

---

## 9. Directory Structure

```
distributed-messaging-queue/
├── cmd/
│   ├── frontend/
│   │   └── main.go              ← Frontend Service entry point
│   ├── metadata/
│   │   └── main.go              ← Metadata Service entry point
│   └── broker/
│       └── main.go              ← Broker Node entry point
├── internal/
│   ├── frontend/
│   │   ├── handler/             ← HTTP handlers (queue, produce, consume)
│   │   └── router.go            ← Route registration
│   ├── metadata/
│   │   ├── handler/             ← Internal API handlers
│   │   ├── storage/postgres/    ← Queue registry, offsets, broker state
│   │   │   └── migrations/      ← SQL migration files
│   │   ├── assignment/          ← Broker assignment logic
│   │   └── healthcheck/         ← Heartbeat tracking, leader election
│   ├── broker/
│   │   ├── log/                 ← Append-only log (segment, index, writer, reader)
│   │   ├── replication/         ← Primary-secondary and cluster replication
│   │   └── handler/             ← Internal HTTP handlers for write/read/replicate
│   ├── models/                  ← Shared data structures (Message, Queue, Partition, etc.)
│   ├── config/                  ← Environment variable parsing
│   └── logging/                 ← Structured JSON logger
├── api/
│   └── openapi.yaml             ← OpenAPI 3.0 spec for Frontend Service
├── scripts/
│   └── db-setup.sh              ← Initialize PostgreSQL schema
├── deployments/
│   ├── podman/
│   │   ├── Containerfile.frontend   ← Multi-stage Podman build for Frontend
│   │   ├── Containerfile.metadata   ← Multi-stage Podman build for Metadata Service
│   │   └── Containerfile.broker     ← Multi-stage Podman build for Broker
│   └── helm/
│       └── dmq/                 ← Helm chart (Chart.yaml, values.yaml, templates/)
│           ├── Chart.yaml
│           ├── values.yaml
│           ├── values-local.yaml
│           └── templates/       ← K8s manifests (Deployments, StatefulSets, Services, etc.)
├── Makefile                     ← build, push, helm-install, helm-upgrade, test, migrate
├── go.mod / go.sum
├── README.md
├── requirement.md               ← This project's requirements
└── architecture.md              ← This document
```

---

## 10. Trade-offs and MVP Limitations

| Limitation | Description | Future direction |
|------------|-------------|-----------------|
| No authentication | All API endpoints are unauthenticated | Add API key or JWT middleware |
| Single Metadata Service | No HA for the metadata service itself | Run metadata on Raft/etcd for leader election |
| HTTP replication | Broker-to-broker replication over HTTP adds overhead | Replace with binary TCP framing or gRPC streaming |
| No compaction | Log compaction (keep only latest value per key) is not implemented | Add a background compaction worker |
| No exactly-once semantics | At-least-once only; consumers may see duplicates | Idempotency keys + dedup window |
| No consumer group rebalancing | Each consumer in a group independently tracks its offset; no partition hand-off | Implement group coordinator with partition assignment protocol |
| File-based log only | Log is stored locally; no shared storage | Use S3-compatible tiered storage for cold segments |

---

## 11. Key Design Decisions

**Why a separate Metadata Service instead of embedding it in the Frontend?**
Separating metadata into its own service allows the Frontend to be truly stateless and scale horizontally. It also gives us a single point to manage cluster topology changes (broker failures, rebalancing) without redeploying the Frontend.

**Why append-only logs instead of a database per broker?**
Append-only logs provide O(1) writes, cheap sequential reads, and natural support for offset-based consumption. This matches how real systems (Kafka, Pulsar) work and is the right data structure to learn from.

**Why support two replication models?**
The two models represent a real engineering trade-off: primary-secondary is simpler to reason about (clear leader, clear write path) but has a single point of write contention per partition. Cluster-of-independent-hosts has better isolation but more complex metadata management. Implementing both teaches the design trade-offs directly through code.
