package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// ErrOffsetNotFound is returned when no committed offset exists yet for a
// (queue, partition, consumer_group) tuple.  Callers should treat this as
// "start from offset 0".
var ErrOffsetNotFound = errors.New("offset not found")

// offsetStore persists consumer group offsets in PostgreSQL.
// All methods accept a queue name (not ID) and resolve the queue_id
// internally via a SQL JOIN, keeping the handler layer free of UUID details.
type offsetStore struct {
	db querier
}

// NewOffsetStore returns an offsetStore backed by the given connection pool.
func NewOffsetStore(pool *pgxpool.Pool) *offsetStore {
	return &offsetStore{db: pool}
}

// GetOffset returns the committed offset for (queueName, group, partitionIdx).
// Returns ErrOffsetNotFound when no row exists yet (consumer has never committed).
func (s *offsetStore) GetOffset(ctx context.Context, queueName, group string, partitionIdx int) (int64, error) {
	const query = `
		SELECT cgo.committed_offset
		FROM   consumer_group_offsets cgo
		JOIN   queues q ON q.id = cgo.queue_id
		WHERE  q.name             = $1
		  AND  cgo.consumer_group = $2
		  AND  cgo.partition_index = $3`

	var offset int64
	err := s.db.QueryRow(ctx, query, queueName, group, partitionIdx).Scan(&offset)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrOffsetNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("GetOffset: %w", err)
	}
	return offset, nil
}

// CommitOffset upserts the committed offset for (queueName, group, partitionIdx).
// The queue_id is resolved via a sub-select so the caller only needs the name.
// A commit is idempotent: re-committing the same offset is a no-op.
func (s *offsetStore) CommitOffset(ctx context.Context, queueName, group string, partitionIdx int, offset int64) error {
	const query = `
		INSERT INTO consumer_group_offsets
		       (queue_id, partition_index, consumer_group, committed_offset)
		SELECT id, $2, $3, $4
		FROM   queues
		WHERE  name = $1
		ON CONFLICT (queue_id, partition_index, consumer_group) DO UPDATE
		  SET committed_offset = EXCLUDED.committed_offset,
		      updated_at       = NOW()`

	tag, err := s.db.Exec(ctx, query, queueName, partitionIdx, group, offset)
	if err != nil {
		return fmt.Errorf("CommitOffset: %w", err)
	}
	// RowsAffected == 0 means the queue name didn't match any row.
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("CommitOffset: %w", models.ErrQueueNotFound)
	}
	return nil
}
