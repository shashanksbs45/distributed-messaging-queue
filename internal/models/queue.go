package models

import (
	"errors"
	"time"
)

// ErrQueueNotFound is returned by the store when no queue matches the requested name.
var ErrQueueNotFound = errors.New("queue not found")

// ErrQueueAlreadyExists is returned by the store on a duplicate queue name insert.
var ErrQueueAlreadyExists = errors.New("queue already exists")

// Queue is the canonical representation of a named message queue and its configuration.
// It is the shared data structure passed between the storage layer and the HTTP layer.
type Queue struct {
	ID                  string    `json:"id"`
	Name                string    `json:"name"`
	PartitionCount      int       `json:"partition_count"`
	ReplicationFactor   int       `json:"replication_factor"`
	RetentionTTLSeconds int       `json:"retention_ttl_seconds"`
	DLQName             string    `json:"dlq_name"`
	CreatedAt           time.Time `json:"created_at"`
}
