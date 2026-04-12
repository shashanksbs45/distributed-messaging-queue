package assignment

import (
	"fmt"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// Assign distributes partitions across the provided healthy brokers using
// round-robin placement.
//
// For each partition index i:
//   - Primary   = brokers[i % len(brokers)]
//   - Replicas  = next (replicationFactor - 1) distinct brokers, wrapping around
//
// The primary and replicas are always distinct because we advance the cursor
// by 1 for each additional replica.
//
// Returns an error when len(brokers) < replicationFactor, because it is
// impossible to satisfy the replication factor with the available brokers.
func Assign(queueID string, partitionCount, replicationFactor int, brokers []models.BrokerNode) ([]models.PartitionAssignment, error) {
	if len(brokers) < replicationFactor {
		return nil, fmt.Errorf(
			"cannot satisfy replication factor %d: only %d healthy broker(s) available",
			replicationFactor, len(brokers),
		)
	}

	n := len(brokers)
	assignments := make([]models.PartitionAssignment, 0, partitionCount)

	for i := range partitionCount {
		primary := brokers[i%n]

		// Collect (replicationFactor - 1) replica brokers, starting at the
		// broker immediately after the primary in round-robin order.
		replicas := make([]string, 0, replicationFactor-1)
		for r := 1; r < replicationFactor; r++ {
			replicas = append(replicas, brokers[(i+r)%n].ID)
		}

		assignments = append(assignments, models.PartitionAssignment{
			QueueID:          queueID,
			PartitionIndex:   i,
			PrimaryBrokerID:  primary.ID,
			ReplicaBrokerIDs: replicas,
		})
	}

	return assignments, nil
}
