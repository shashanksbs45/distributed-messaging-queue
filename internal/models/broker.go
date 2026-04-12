package models

import (
	"errors"
	"time"
)

// ErrBrokerNotFound is returned when no broker matches the requested ID.
var ErrBrokerNotFound = errors.New("broker not found")

// ErrBrokerUnhealthy is returned when an operation targets a broker that is currently unhealthy.
var ErrBrokerUnhealthy = errors.New("broker unhealthy")

// BrokerNode represents a single broker instance as tracked by the Metadata Service.
// Status is kept current via periodic heartbeats; see architecture.md §5.2.
type BrokerNode struct {
	ID            string    `json:"id"`
	Address       string    `json:"address"`
	Status        string    `json:"status"` // "healthy" | "unhealthy"
	LastHeartbeat time.Time `json:"last_heartbeat"`
}

// PartitionAssignment records which broker owns a partition (as primary) and which
// brokers hold replicas. It mirrors the partition_assignments table in PostgreSQL.
type PartitionAssignment struct {
	QueueID         string   `json:"queue_id"`
	PartitionIndex  int      `json:"partition_index"`
	PrimaryBrokerID string   `json:"primary_broker_id"`
	ReplicaBrokerIDs []string `json:"replica_broker_ids"`
}
