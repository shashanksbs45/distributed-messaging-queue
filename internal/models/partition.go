package models

import "errors"

// ErrPartitionNotFound is returned when no partition matches the requested queue/index pair.
var ErrPartitionNotFound = errors.New("partition not found")

// Partition describes the current state of a single queue partition, including
// which brokers hold the primary and replica copies and the latest committed offset.
type Partition struct {
	QueueName     string   `json:"queue_name"`
	Index         int      `json:"index"`
	PrimaryBroker string   `json:"primary_broker"`
	Replicas      []string `json:"replicas"`
	LatestOffset  int64    `json:"latest_offset"`
}
