package healthcheck

import (
	"context"
	"log/slog"
	"time"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/config"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// BrokerStore is the subset of the postgres broker store used by the Checker.
// Defined here, alongside the code that uses it, per project conventions.
type BrokerStore interface {
	MarkStaleBrokersUnhealthy(ctx context.Context, olderThan time.Duration) ([]string, error)
	GetBroker(ctx context.Context, id string) (models.BrokerNode, error)
}

// PartitionStore is the subset of the postgres partition store used by the Checker.
type PartitionStore interface {
	ListPartitionsByPrimaryBroker(ctx context.Context, brokerID string) ([]models.PartitionAssignment, error)
	PromoteReplica(ctx context.Context, queueID string, partitionIdx int, newPrimaryID string) error
}

// Checker is a background job that periodically:
//  1. Marks brokers unhealthy when their heartbeat is overdue.
//  2. Promotes a healthy replica to primary for any partition whose primary
//     broker just became unhealthy.
//
// Start blocks until ctx is cancelled; run it in a goroutine.
type Checker struct {
	cfg        config.MetadataConfig
	brokers    BrokerStore
	partitions PartitionStore
	logger     *slog.Logger
}

// New creates a Checker.  Call Start to begin the background loop.
func New(cfg config.MetadataConfig, brokers BrokerStore, partitions PartitionStore, logger *slog.Logger) *Checker {
	return &Checker{
		cfg:        cfg,
		brokers:    brokers,
		partitions: partitions,
		logger:     logger,
	}
}

// Start runs the heartbeat check loop.  It returns when ctx is cancelled.
// Intended to be called in a dedicated goroutine:
//
//	go checker.Start(ctx)
func (c *Checker) Start(ctx context.Context) {
	interval := time.Duration(c.cfg.HeartbeatCheckIntervalSeconds) * time.Second
	if interval <= 0 {
		interval = 5 * time.Second
	}

	// A broker is considered stale when it has missed (threshold × interval)
	// worth of heartbeats.  For example, threshold=3 and interval=5 s means a
	// broker must be silent for at least 15 s before it is marked unhealthy.
	staleness := time.Duration(c.cfg.HeartbeatMissThreshold) * interval

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	c.logger.Info("healthcheck started",
		"check_interval", interval,
		"staleness_threshold", staleness,
	)

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("healthcheck stopped")
			return
		case <-ticker.C:
			c.runOnce(ctx, staleness)
		}
	}
}

// runOnce executes a single healthcheck cycle.  Errors are logged but never
// returned; a transient DB error should not crash the loop.
func (c *Checker) runOnce(ctx context.Context, staleness time.Duration) {
	// Step 1: find and mark stale brokers.
	unhealthyIDs, err := c.brokers.MarkStaleBrokersUnhealthy(ctx, staleness)
	if err != nil {
		c.logger.WarnContext(ctx, "failed to mark stale brokers", "error", err)
		return
	}

	if len(unhealthyIDs) == 0 {
		return // nothing to do
	}

	c.logger.WarnContext(ctx, "brokers marked unhealthy", "count", len(unhealthyIDs), "ids", unhealthyIDs)

	// Step 2: for each newly unhealthy broker, promote a healthy replica to
	// primary for every partition that broker was responsible for.
	for _, brokerID := range unhealthyIDs {
		c.promoteReplicasFor(ctx, brokerID)
	}
}

// promoteReplicasFor finds all partitions whose primary is brokerID and
// attempts to promote the first healthy replica in each.
func (c *Checker) promoteReplicasFor(ctx context.Context, failedBrokerID string) {
	affected, err := c.partitions.ListPartitionsByPrimaryBroker(ctx, failedBrokerID)
	if err != nil {
		c.logger.WarnContext(ctx, "could not list partitions for failed broker",
			"broker_id", failedBrokerID, "error", err)
		return
	}

	for _, a := range affected {
		c.promoteFirstHealthyReplica(ctx, a, failedBrokerID)
	}
}

// promoteFirstHealthyReplica iterates the replica list for a partition and
// promotes the first replica whose broker status is "healthy".
// If no healthy replica is available the partition is left without a primary
// and will 503 on the next routing query — this is the correct behaviour
// (availability requires at least one healthy copy).
func (c *Checker) promoteFirstHealthyReplica(ctx context.Context, a models.PartitionAssignment, failedBrokerID string) {
	for _, replicaID := range a.ReplicaBrokerIDs {
		broker, err := c.brokers.GetBroker(ctx, replicaID)
		if err != nil {
			c.logger.WarnContext(ctx, "could not fetch replica broker",
				"replica_id", replicaID, "error", err)
			continue
		}

		if broker.Status != "healthy" {
			continue
		}

		// Promote this replica to primary.
		if err := c.partitions.PromoteReplica(ctx, a.QueueID, a.PartitionIndex, replicaID); err != nil {
			c.logger.WarnContext(ctx, "replica promotion failed",
				"queue_id", a.QueueID, "partition", a.PartitionIndex,
				"new_primary", replicaID, "error", err)
			return
		}

		c.logger.WarnContext(ctx, "replica promoted to primary",
			"queue_id", a.QueueID, "partition", a.PartitionIndex,
			"failed_primary", failedBrokerID, "new_primary", replicaID)
		return
	}

	// No healthy replica available — log and leave the partition leaderless.
	c.logger.ErrorContext(ctx, "no healthy replica available for partition",
		"queue_id", a.QueueID, "partition", a.PartitionIndex,
		"failed_primary", failedBrokerID)
}
