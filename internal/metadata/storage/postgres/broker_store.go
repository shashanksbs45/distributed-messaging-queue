package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// brokerStore handles persistence of broker node records in PostgreSQL.
// Broker rows are created/updated via heartbeats; the healthcheck background
// job marks brokers unhealthy when heartbeats stop arriving.
type brokerStore struct {
	db querier
}

// NewBrokerStore returns a brokerStore backed by the given connection pool.
func NewBrokerStore(pool *pgxpool.Pool) *brokerStore {
	return &brokerStore{db: pool}
}

// UpsertBroker inserts a broker node on its first heartbeat, or updates its
// address, status ("healthy"), and last_heartbeat_at on subsequent heartbeats.
// This is the only write path for broker registration.
func (s *brokerStore) UpsertBroker(ctx context.Context, b models.BrokerNode) error {
	const query = `
		INSERT INTO broker_nodes (id, address, status, last_heartbeat_at)
		VALUES ($1, $2, 'healthy', NOW())
		ON CONFLICT (id) DO UPDATE
		  SET address           = EXCLUDED.address,
		      status            = 'healthy',
		      last_heartbeat_at = NOW()`

	if _, err := s.db.Exec(ctx, query, b.ID, b.Address); err != nil {
		return fmt.Errorf("UpsertBroker: %w", err)
	}
	return nil
}

// GetBroker returns a single broker node by its ID.
// Returns models.ErrBrokerNotFound when no row matches.
func (s *brokerStore) GetBroker(ctx context.Context, id string) (models.BrokerNode, error) {
	const query = `
		SELECT id, address, status, last_heartbeat_at
		FROM broker_nodes
		WHERE id = $1`

	var b models.BrokerNode
	err := s.db.QueryRow(ctx, query, id).Scan(
		&b.ID, &b.Address, &b.Status, &b.LastHeartbeat,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.BrokerNode{}, models.ErrBrokerNotFound
	}
	if err != nil {
		return models.BrokerNode{}, fmt.Errorf("GetBroker: %w", err)
	}
	return b, nil
}

// ListBrokers returns all known broker nodes ordered by ID.
func (s *brokerStore) ListBrokers(ctx context.Context) ([]models.BrokerNode, error) {
	const query = `
		SELECT id, address, status, last_heartbeat_at
		FROM broker_nodes
		ORDER BY id`

	return s.scanBrokers(ctx, query)
}

// ListHealthyBrokers returns only brokers whose status is "healthy".
// Used by the assignment logic when a new queue is created.
func (s *brokerStore) ListHealthyBrokers(ctx context.Context) ([]models.BrokerNode, error) {
	const query = `
		SELECT id, address, status, last_heartbeat_at
		FROM broker_nodes
		WHERE status = 'healthy'
		ORDER BY id`

	return s.scanBrokers(ctx, query)
}

// MarkStaleBrokersUnhealthy marks every broker whose last heartbeat arrived
// more than olderThan ago as "unhealthy". It returns the IDs of all brokers
// that were just transitioned from healthy → unhealthy so the healthcheck can
// trigger replica promotion for their partitions.
//
// olderThan must be positive; a zero or negative value is almost certainly a
// caller bug and would match every broker (zero → NOW(), negative → future),
// so the function rejects it outright.
func (s *brokerStore) MarkStaleBrokersUnhealthy(ctx context.Context, olderThan time.Duration) ([]string, error) {
	if olderThan <= 0 {
		return nil, fmt.Errorf("MarkStaleBrokersUnhealthy: olderThan must be positive, got %v", olderThan)
	}

	// make_interval(secs => $1) accepts a float8, so sub-second precision is
	// preserved and no string concatenation is needed.
	const query = `
		UPDATE broker_nodes
		SET status = 'unhealthy'
		WHERE status = 'healthy'
		  AND last_heartbeat_at < NOW() - make_interval(secs => $1)
		RETURNING id`

	rows, err := s.db.Query(ctx, query, olderThan.Seconds())
	if err != nil {
		return nil, fmt.Errorf("MarkStaleBrokersUnhealthy: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("MarkStaleBrokersUnhealthy scan: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("MarkStaleBrokersUnhealthy rows: %w", err)
	}
	return ids, nil
}

// scanBrokers executes a SELECT query and collects broker rows into a slice.
func (s *brokerStore) scanBrokers(ctx context.Context, query string, args ...any) ([]models.BrokerNode, error) {
	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("broker query: %w", err)
	}
	defer rows.Close()

	brokers := make([]models.BrokerNode, 0)
	for rows.Next() {
		var b models.BrokerNode
		if err := rows.Scan(&b.ID, &b.Address, &b.Status, &b.LastHeartbeat); err != nil {
			return nil, fmt.Errorf("broker scan: %w", err)
		}
		brokers = append(brokers, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("broker rows: %w", err)
	}
	return brokers, nil
}
