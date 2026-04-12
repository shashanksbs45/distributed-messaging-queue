package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// pgUniqueViolation is the PostgreSQL SQLSTATE code for unique-constraint violations.
const pgUniqueViolation = "23505"

// querier is the subset of pgxpool.Pool that queueStore actually uses.
// Defined here, alongside the code that uses it, so tests can inject a mock
// without the production type leaking into the interface.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	// Begin opens a transaction; needed for CreateQueueWithPartitions.
	Begin(ctx context.Context) (pgx.Tx, error)
}

// queueStore handles persistence of queue records in PostgreSQL.
// All methods require a context so callers can enforce deadlines and carry
// request-scoped values (e.g. trace IDs) through to the database layer.
type queueStore struct {
	db querier
}

// NewQueueStore returns a queueStore backed by the given connection pool.
func NewQueueStore(pool *pgxpool.Pool) *queueStore {
	return &queueStore{db: pool}
}

// CreateQueue inserts a new queue row and returns the fully-populated record
// (including the database-generated ID and created_at timestamp).
// Returns models.ErrQueueAlreadyExists if the name is already taken.
func (s *queueStore) CreateQueue(ctx context.Context, q models.Queue) (models.Queue, error) {
	const query = `
		INSERT INTO queues (name, partition_count, replication_factor, retention_ttl_seconds, dlq_name)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, name, partition_count, replication_factor, retention_ttl_seconds, dlq_name, created_at`

	var created models.Queue
	err := s.db.QueryRow(ctx, query,
		q.Name, q.PartitionCount, q.ReplicationFactor, q.RetentionTTLSeconds, q.DLQName,
	).Scan(
		&created.ID,
		&created.Name,
		&created.PartitionCount,
		&created.ReplicationFactor,
		&created.RetentionTTLSeconds,
		&created.DLQName,
		&created.CreatedAt,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return models.Queue{}, models.ErrQueueAlreadyExists
		}
		return models.Queue{}, fmt.Errorf("CreateQueue: %w", err)
	}
	return created, nil
}

// GetQueue fetches a single queue by name.
// Returns models.ErrQueueNotFound if no row matches.
func (s *queueStore) GetQueue(ctx context.Context, name string) (models.Queue, error) {
	const query = `
		SELECT id, name, partition_count, replication_factor, retention_ttl_seconds, dlq_name, created_at
		FROM queues
		WHERE name = $1`

	var q models.Queue
	err := s.db.QueryRow(ctx, query, name).Scan(
		&q.ID,
		&q.Name,
		&q.PartitionCount,
		&q.ReplicationFactor,
		&q.RetentionTTLSeconds,
		&q.DLQName,
		&q.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Queue{}, models.ErrQueueNotFound
	}
	if err != nil {
		return models.Queue{}, fmt.Errorf("GetQueue: %w", err)
	}
	return q, nil
}

// ListQueues returns all queues ordered by creation time (oldest first).
// Returns an empty slice (not nil) when no queues exist.
func (s *queueStore) ListQueues(ctx context.Context) ([]models.Queue, error) {
	const query = `
		SELECT id, name, partition_count, replication_factor, retention_ttl_seconds, dlq_name, created_at
		FROM queues
		ORDER BY created_at ASC`

	rows, err := s.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("ListQueues: %w", err)
	}
	defer rows.Close()

	queues := make([]models.Queue, 0)
	for rows.Next() {
		var q models.Queue
		if err := rows.Scan(
			&q.ID,
			&q.Name,
			&q.PartitionCount,
			&q.ReplicationFactor,
			&q.RetentionTTLSeconds,
			&q.DLQName,
			&q.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("ListQueues scan: %w", err)
		}
		queues = append(queues, q)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ListQueues rows: %w", err)
	}
	return queues, nil
}

// DeleteQueue removes a queue by name. Dependent rows in partition_assignments
// and consumer_group_offsets are removed automatically via ON DELETE CASCADE.
// Returns models.ErrQueueNotFound if the queue does not exist.
func (s *queueStore) DeleteQueue(ctx context.Context, name string) error {
	const query = `DELETE FROM queues WHERE name = $1`

	tag, err := s.db.Exec(ctx, query, name)
	if err != nil {
		return fmt.Errorf("DeleteQueue: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return models.ErrQueueNotFound
	}
	return nil
}

// CreateQueueWithPartitions atomically inserts a queue row and its partition
// assignments in a single transaction.  makeAssignments is called with the
// database-generated queue ID after the queue row is inserted; the returned
// assignments are inserted within the same transaction.  If makeAssignments
// returns an error, or any insert fails, the entire transaction is rolled back
// and no rows are persisted.
func (s *queueStore) CreateQueueWithPartitions(
	ctx context.Context,
	q models.Queue,
	makeAssignments func(queueID string) ([]models.PartitionAssignment, error),
) (models.Queue, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return models.Queue{}, fmt.Errorf("CreateQueueWithPartitions begin tx: %w", err)
	}

	created, err := createInTx(ctx, tx, q, makeAssignments)
	if err != nil {
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			return models.Queue{}, fmt.Errorf("CreateQueueWithPartitions rollback failed: %v (cause: %w)", rbErr, err)
		}
		return models.Queue{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return models.Queue{}, fmt.Errorf("CreateQueueWithPartitions commit: %w", err)
	}
	return created, nil
}

// createInTx performs the queue row insert followed by the partition assignment
// inserts using an already-open transaction.  It neither commits nor rolls back;
// that responsibility stays with CreateQueueWithPartitions.
func createInTx(
	ctx context.Context,
	tx pgx.Tx,
	q models.Queue,
	makeAssignments func(string) ([]models.PartitionAssignment, error),
) (models.Queue, error) {
	const queueQuery = `
		INSERT INTO queues (name, partition_count, replication_factor, retention_ttl_seconds, dlq_name)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, name, partition_count, replication_factor, retention_ttl_seconds, dlq_name, created_at`

	var created models.Queue
	err := tx.QueryRow(ctx, queueQuery,
		q.Name, q.PartitionCount, q.ReplicationFactor, q.RetentionTTLSeconds, q.DLQName,
	).Scan(
		&created.ID, &created.Name, &created.PartitionCount,
		&created.ReplicationFactor, &created.RetentionTTLSeconds,
		&created.DLQName, &created.CreatedAt,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return models.Queue{}, models.ErrQueueAlreadyExists
		}
		return models.Queue{}, fmt.Errorf("insert queue: %w", err)
	}

	assignments, err := makeAssignments(created.ID)
	if err != nil {
		return models.Queue{}, err
	}

	if len(assignments) == 0 {
		return created, nil
	}
	// Build a single multi-row INSERT for all partition assignments.
	const cols = 4
	placeholders := make([]string, len(assignments))
	partArgs := make([]any, 0, len(assignments)*cols)
	for i, a := range assignments {
		base := i * cols
		placeholders[i] = fmt.Sprintf("($%d,$%d,$%d,$%d)", base+1, base+2, base+3, base+4)
		if a.QueueID != "" && a.QueueID != created.ID {
			return models.Queue{}, fmt.Errorf("insert partitions: mismatched queue_id %q (expected %q)", a.QueueID, created.ID)
		}
		partArgs = append(partArgs, created.ID, a.PartitionIndex, a.PrimaryBrokerID, a.ReplicaBrokerIDs)
	}
	partQuery := `INSERT INTO partition_assignments
		       (queue_id, partition_index, primary_broker_id, replica_broker_ids) VALUES ` +
		strings.Join(placeholders, ",")

	if _, err := tx.Exec(ctx, partQuery, partArgs...); err != nil {
		return models.Queue{}, fmt.Errorf("insert partitions: %w", err)
	}

	return created, nil
}

// isUniqueViolation reports whether err is a PostgreSQL unique-constraint violation.
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation
}
