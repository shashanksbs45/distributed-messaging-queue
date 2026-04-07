package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	pgxmock "github.com/pashagolub/pgxmock/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// queueCols lists the columns returned by every SELECT / RETURNING on the queues table,
// in the same order as the Scan calls in queue_store.go.
var queueCols = []string{
	"id", "name", "partition_count", "replication_factor",
	"retention_ttl_seconds", "dlq_name", "created_at",
}

// newTestStore creates a QueueStore wired to a fresh pgxmock pool.
// The returned mock is used to set expectations and verify them at the end of each test.
func newTestStore(t *testing.T) (*QueueStore, pgxmock.PgxPoolIface) {
	t.Helper()
	mock, err := pgxmock.NewPool()
	require.NoError(t, err, "pgxmock.NewPool should not fail")
	return &QueueStore{db: mock}, mock
}

// sampleQueue returns a Queue value ready to pass to CreateQueue.
// The ID and CreatedAt fields are intentionally zero — the DB generates them.
func sampleQueue() models.Queue {
	return models.Queue{
		Name:                "orders",
		PartitionCount:      3,
		ReplicationFactor:   2,
		RetentionTTLSeconds: 86400,
		DLQName:             "orders-dlq",
	}
}

// ---- CreateQueue ---------------------------------------------------------

func TestCreateQueue_Success(t *testing.T) {
	store, mock := newTestStore(t)
	ctx := context.Background()
	q := sampleQueue()
	now := time.Now()

	mock.ExpectQuery("INSERT INTO queues").
		WithArgs(q.Name, q.PartitionCount, q.ReplicationFactor, q.RetentionTTLSeconds, q.DLQName).
		WillReturnRows(pgxmock.NewRows(queueCols).
			AddRow("abc-123", q.Name, q.PartitionCount, q.ReplicationFactor, q.RetentionTTLSeconds, q.DLQName, now))

	created, err := store.CreateQueue(ctx, q)

	require.NoError(t, err)
	assert.Equal(t, "abc-123", created.ID)
	assert.Equal(t, q.Name, created.Name)
	assert.Equal(t, q.PartitionCount, created.PartitionCount)
	assert.Equal(t, q.ReplicationFactor, created.ReplicationFactor)
	assert.Equal(t, q.RetentionTTLSeconds, created.RetentionTTLSeconds)
	assert.Equal(t, q.DLQName, created.DLQName)
	assert.Equal(t, now, created.CreatedAt)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCreateQueue_Duplicate(t *testing.T) {
	store, mock := newTestStore(t)
	ctx := context.Background()
	q := sampleQueue()

	// Simulate PostgreSQL unique-constraint violation (SQLSTATE 23505).
	mock.ExpectQuery("INSERT INTO queues").
		WithArgs(q.Name, q.PartitionCount, q.ReplicationFactor, q.RetentionTTLSeconds, q.DLQName).
		WillReturnError(&pgconn.PgError{Code: pgUniqueViolation})

	_, err := store.CreateQueue(ctx, q)

	require.Error(t, err)
	assert.True(t, errors.Is(err, models.ErrQueueAlreadyExists),
		"expected ErrQueueAlreadyExists, got: %v", err)
	require.NoError(t, mock.ExpectationsWereMet())
}

// ---- GetQueue ------------------------------------------------------------

func TestGetQueue_Found(t *testing.T) {
	store, mock := newTestStore(t)
	ctx := context.Background()
	now := time.Now()

	mock.ExpectQuery("SELECT .* FROM queues").
		WithArgs("orders").
		WillReturnRows(pgxmock.NewRows(queueCols).
			AddRow("abc-123", "orders", 3, 2, 86400, "orders-dlq", now))

	q, err := store.GetQueue(ctx, "orders")

	require.NoError(t, err)
	assert.Equal(t, "abc-123", q.ID)
	assert.Equal(t, "orders", q.Name)
	assert.Equal(t, 3, q.PartitionCount)
	assert.Equal(t, 2, q.ReplicationFactor)
	assert.Equal(t, 86400, q.RetentionTTLSeconds)
	assert.Equal(t, "orders-dlq", q.DLQName)
	assert.Equal(t, now, q.CreatedAt)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestGetQueue_NotFound(t *testing.T) {
	store, mock := newTestStore(t)
	ctx := context.Background()

	mock.ExpectQuery("SELECT .* FROM queues").
		WithArgs("missing").
		WillReturnError(pgx.ErrNoRows)

	_, err := store.GetQueue(ctx, "missing")

	require.Error(t, err)
	assert.True(t, errors.Is(err, models.ErrQueueNotFound),
		"expected ErrQueueNotFound, got: %v", err)
	require.NoError(t, mock.ExpectationsWereMet())
}

// ---- ListQueues ----------------------------------------------------------

func TestListQueues_Empty(t *testing.T) {
	store, mock := newTestStore(t)
	ctx := context.Background()

	mock.ExpectQuery("SELECT .* FROM queues").
		WillReturnRows(pgxmock.NewRows(queueCols)) // zero rows

	queues, err := store.ListQueues(ctx)

	require.NoError(t, err)
	assert.NotNil(t, queues, "result should be an empty slice, not nil")
	assert.Empty(t, queues)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestListQueues_WithItems(t *testing.T) {
	store, mock := newTestStore(t)
	ctx := context.Background()
	now := time.Now()

	mock.ExpectQuery("SELECT .* FROM queues").
		WillReturnRows(pgxmock.NewRows(queueCols).
			AddRow("id-1", "orders", 3, 2, 86400, "orders-dlq", now).
			AddRow("id-2", "events", 1, 1, 3600, "", now))

	queues, err := store.ListQueues(ctx)

	require.NoError(t, err)
	require.Len(t, queues, 2)
	assert.Equal(t, "id-1", queues[0].ID)
	assert.Equal(t, "orders", queues[0].Name)
	assert.Equal(t, "id-2", queues[1].ID)
	assert.Equal(t, "events", queues[1].Name)
	require.NoError(t, mock.ExpectationsWereMet())
}

// ---- DeleteQueue ---------------------------------------------------------

func TestDeleteQueue_Success(t *testing.T) {
	store, mock := newTestStore(t)
	ctx := context.Background()

	// RowsAffected == 1 → queue existed and was removed.
	mock.ExpectExec("DELETE FROM queues").
		WithArgs("orders").
		WillReturnResult(pgxmock.NewResult("DELETE", 1))

	err := store.DeleteQueue(ctx, "orders")

	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDeleteQueue_NotFound(t *testing.T) {
	store, mock := newTestStore(t)
	ctx := context.Background()

	// RowsAffected == 0 → no row matched; the queue did not exist.
	mock.ExpectExec("DELETE FROM queues").
		WithArgs("ghost").
		WillReturnResult(pgxmock.NewResult("DELETE", 0))

	err := store.DeleteQueue(ctx, "ghost")

	require.Error(t, err)
	assert.True(t, errors.Is(err, models.ErrQueueNotFound),
		"expected ErrQueueNotFound, got: %v", err)
	require.NoError(t, mock.ExpectationsWereMet())
    
}
