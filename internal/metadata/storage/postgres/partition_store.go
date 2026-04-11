package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// partitionStore handles persistence of partition assignment records.
// Each row maps a (queue, partition_index) pair to a primary broker and
// zero or more replica brokers.
type partitionStore struct {
	db querier
}

// NewPartitionStore returns a partitionStore backed by the given connection pool.
func NewPartitionStore(pool *pgxpool.Pool) *partitionStore {
	return &partitionStore{db: pool}
}

// CreatePartitions bulk-inserts partition assignment rows in a single query.
// Queue creation uses queueStore.CreateQueueWithPartitions instead, which wraps
// the queue insert and these inserts in a single transaction.  This method is
// retained for other callers that already manage their own transaction boundary.
func (s *partitionStore) CreatePartitions(ctx context.Context, assignments []models.PartitionAssignment) error {
	if len(assignments) == 0 {
		return nil
	}

	// Build a single multi-row INSERT rather than one round-trip per partition.
	// e.g. VALUES ($1,$2,$3,$4), ($5,$6,$7,$8), ...
	const cols = 4
	placeholders := make([]string, len(assignments))
	args := make([]any, 0, len(assignments)*cols)

	for i, a := range assignments {
		base := i * cols
		placeholders[i] = fmt.Sprintf("($%d,$%d,$%d,$%d)", base+1, base+2, base+3, base+4)
		args = append(args, a.QueueID, a.PartitionIndex, a.PrimaryBrokerID, a.ReplicaBrokerIDs)
	}

	query := `INSERT INTO partition_assignments
		       (queue_id, partition_index, primary_broker_id, replica_broker_ids) VALUES ` +
		strings.Join(placeholders, ",")

	if _, err := s.db.Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("CreatePartitions: %w", err)
	}
	return nil
}

// ListPartitions returns all partition assignments for a queue, ordered by
// partition index.  Used by the healthcheck when demoting a failed primary.
func (s *partitionStore) ListPartitions(ctx context.Context, queueID string) ([]models.PartitionAssignment, error) {
	const query = `
		SELECT queue_id, partition_index, primary_broker_id, replica_broker_ids
		FROM partition_assignments
		WHERE queue_id = $1
		ORDER BY partition_index`

	rows, err := s.db.Query(ctx, query, queueID)
	if err != nil {
		return nil, fmt.Errorf("ListPartitions: %w", err)
	}
	defer rows.Close()

	var assignments []models.PartitionAssignment
	for rows.Next() {
		var a models.PartitionAssignment
		if err := rows.Scan(
			&a.QueueID, &a.PartitionIndex, &a.PrimaryBrokerID, &a.ReplicaBrokerIDs,
		); err != nil {
			return nil, fmt.Errorf("ListPartitions scan: %w", err)
		}
		assignments = append(assignments, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ListPartitions rows: %w", err)
	}
	return assignments, nil
}

// ListPartitionsByPrimaryBroker returns all partition assignments whose primary
// broker matches brokerID.  Called by the healthcheck to find which partitions
// need a new primary after a broker failure.
func (s *partitionStore) ListPartitionsByPrimaryBroker(ctx context.Context, brokerID string) ([]models.PartitionAssignment, error) {
	const query = `
		SELECT queue_id, partition_index, primary_broker_id, replica_broker_ids
		FROM partition_assignments
		WHERE primary_broker_id = $1`

	rows, err := s.db.Query(ctx, query, brokerID)
	if err != nil {
		return nil, fmt.Errorf("ListPartitionsByPrimaryBroker: %w", err)
	}
	defer rows.Close()

	var assignments []models.PartitionAssignment
	for rows.Next() {
		var a models.PartitionAssignment
		if err := rows.Scan(
			&a.QueueID, &a.PartitionIndex, &a.PrimaryBrokerID, &a.ReplicaBrokerIDs,
		); err != nil {
			return nil, fmt.Errorf("ListPartitionsByPrimaryBroker scan: %w", err)
		}
		assignments = append(assignments, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ListPartitionsByPrimaryBroker rows: %w", err)
	}
	return assignments, nil
}

// PromoteReplica promotes newPrimaryID to primary for the given partition and
// removes it from the replica_broker_ids list to keep the sets disjoint.
// Called by the healthcheck when the current primary is detected as unhealthy.
func (s *partitionStore) PromoteReplica(ctx context.Context, queueID string, partitionIdx int, newPrimaryID string) error {
	const query = `
		UPDATE partition_assignments
		SET primary_broker_id  = $3,
		    -- remove the promoted broker from the replica list so it isn't
		    -- tracked as both primary and replica simultaneously.
		    replica_broker_ids = array_remove(replica_broker_ids, $3),
		    updated_at         = NOW()
		WHERE queue_id = $1 AND partition_index = $2`

	tag, err := s.db.Exec(ctx, query, queueID, partitionIdx, newPrimaryID)
	if err != nil {
		return fmt.Errorf("PromoteReplica: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("PromoteReplica: no partition found (queue_id=%s, idx=%d)", queueID, partitionIdx)
	}
	return nil
}

// GetRoutingForQueue returns the resolved broker addresses (not just IDs) for
// every partition in the named queue.  A single SQL query joins queues,
// partition_assignments, and broker_nodes so the caller receives ready-to-use
// HTTP addresses without additional lookups.
func (s *partitionStore) GetRoutingForQueue(ctx context.Context, queueName string) ([]models.PartitionRouting, error) {
	// The subquery resolves replica IDs to addresses in one pass using
	// a correlated ARRAY() constructor.  Replicas whose broker row has been
	// deleted (e.g. decommissioned) are silently omitted.
	const query = `
		SELECT
		    pa.partition_index,
		    COALESCE(pb.address, '') AS primary_broker_addr,
		    ARRAY(
		        SELECT bn.address
		        FROM   broker_nodes bn
		        WHERE  bn.id = ANY(pa.replica_broker_ids)
		        ORDER  BY bn.id
		    ) AS replica_broker_addrs
		FROM   partition_assignments pa
		JOIN   queues q ON q.id = pa.queue_id
		LEFT   JOIN broker_nodes pb ON pb.id = pa.primary_broker_id
		WHERE  q.name = $1
		ORDER  BY pa.partition_index`

	rows, err := s.db.Query(ctx, query, queueName)
	if err != nil {
		return nil, fmt.Errorf("GetRoutingForQueue: %w", err)
	}
	defer rows.Close()

	var routing []models.PartitionRouting
	for rows.Next() {
		var r models.PartitionRouting
		if err := rows.Scan(
			&r.PartitionIndex, &r.PrimaryBrokerAddr, &r.ReplicaBrokerAddrs,
		); err != nil {
			return nil, fmt.Errorf("GetRoutingForQueue scan: %w", err)
		}
		routing = append(routing, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("GetRoutingForQueue rows: %w", err)
	}
	return routing, nil
}
