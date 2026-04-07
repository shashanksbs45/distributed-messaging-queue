package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// pgUniqueViolation is the PostgreSQL SQLSTATE code for unique-constraint violations.
const pgUniqueViolation = "23505"

// querier is the subset of pgxpool.Pool that QueueStore actually uses.
// Defined here, alongside the code that uses it, so tests can inject a mock
// without the production type leaking into the interface.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// QueueStore handles persistence of queue records in PostgreSQL.
// All methods require a context so callers can enforce deadlines and carry
// request-scoped values (e.g. trace IDs) through to the database layer.
type QueueStore struct {
	db querier
}

// NewQueueStore returns a QueueStore backed by the given connection pool.
func NewQueueStore(pool *pgxpool.Pool) *QueueStore {
	return &QueueStore{db: pool}
}

// CreateQueue inserts a new queue row and returns the fully-populated record
// (including the database-generated ID and created_at timestamp).
// Returns models.ErrQueueAlreadyExists if the name is already taken.
func (s *QueueStore) CreateQueue(ctx context.Context, q models.Queue) (models.Queue, error) {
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
func (s *QueueStore) GetQueue(ctx context.Context, name string) (models.Queue, error) {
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
func (s *QueueStore) ListQueues(ctx context.Context) ([]models.Queue, error) {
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
func (s *QueueStore) DeleteQueue(ctx context.Context, name string) error {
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

// isUniqueViolation reports whether err is a PostgreSQL unique-constraint violation.
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation
}
