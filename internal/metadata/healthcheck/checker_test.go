package healthcheck

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/config"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/logging"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// ---- fakes -------------------------------------------------------------------

type fakeBrokerStore struct {
	staleBrokerIDs []string
	staleErr       error
	brokers        map[string]models.BrokerNode
}

func (f *fakeBrokerStore) MarkStaleBrokersUnhealthy(_ context.Context, _ time.Duration) ([]string, error) {
	return f.staleBrokerIDs, f.staleErr
}

func (f *fakeBrokerStore) GetBroker(_ context.Context, id string) (models.BrokerNode, error) {
	b, ok := f.brokers[id]
	if !ok {
		return models.BrokerNode{}, models.ErrBrokerNotFound
	}
	return b, nil
}

type fakePartitionStore struct {
	// partitionsByBroker maps brokerID → assignments it is primary for.
	partitionsByBroker map[string][]models.PartitionAssignment

	// promoted tracks (queueID, partitionIdx, newPrimaryID) calls.
	promoted []promotionCall
	// promoteErr causes PromoteReplica to return an error.
	promoteErr error
}

type promotionCall struct {
	queueID      string
	partitionIdx int
	newPrimaryID string
}

func (f *fakePartitionStore) ListPartitionsByPrimaryBroker(_ context.Context, brokerID string) ([]models.PartitionAssignment, error) {
	return f.partitionsByBroker[brokerID], nil
}

func (f *fakePartitionStore) PromoteReplica(_ context.Context, queueID string, partitionIdx int, newPrimaryID string) error {
	if f.promoteErr != nil {
		return f.promoteErr
	}
	f.promoted = append(f.promoted, promotionCall{queueID, partitionIdx, newPrimaryID})
	return nil
}

// ---- helpers -----------------------------------------------------------------

func newTestChecker(bs BrokerStore, ps PartitionStore) *Checker {
	cfg := config.MetadataConfig{
		HeartbeatCheckIntervalSeconds: 5,
		HeartbeatMissThreshold:        3,
	}
	return New(cfg, bs, ps, logging.New("error"))
}

// ---- tests -------------------------------------------------------------------

func TestRunOnce_NoBrokersBecomeUnhealthy(t *testing.T) {
	bs := &fakeBrokerStore{staleBrokerIDs: nil}
	ps := &fakePartitionStore{}
	c := newTestChecker(bs, ps)

	c.runOnce(context.Background(), 15*time.Second)

	assert.Empty(t, ps.promoted, "no promotions should occur when nothing is stale")
}

func TestRunOnce_StaleErrorIsHandledGracefully(t *testing.T) {
	bs := &fakeBrokerStore{staleErr: errors.New("db down")}
	ps := &fakePartitionStore{}
	c := newTestChecker(bs, ps)

	// Should not panic; the loop continues on DB errors.
	require.NotPanics(t, func() {
		c.runOnce(context.Background(), 15*time.Second)
	})
	assert.Empty(t, ps.promoted)
}

func TestRunOnce_UnhealthyPrimaryWithHealthyReplica_Promotes(t *testing.T) {
	bs := &fakeBrokerStore{
		staleBrokerIDs: []string{"broker-0"},
		brokers: map[string]models.BrokerNode{
			"broker-1": {ID: "broker-1", Status: "healthy"},
		},
	}
	ps := &fakePartitionStore{
		partitionsByBroker: map[string][]models.PartitionAssignment{
			"broker-0": {
				{QueueID: "q1", PartitionIndex: 0, PrimaryBrokerID: "broker-0", ReplicaBrokerIDs: []string{"broker-1"}},
			},
		},
	}
	c := newTestChecker(bs, ps)

	c.runOnce(context.Background(), 15*time.Second)

	require.Len(t, ps.promoted, 1)
	assert.Equal(t, "q1", ps.promoted[0].queueID)
	assert.Equal(t, 0, ps.promoted[0].partitionIdx)
	assert.Equal(t, "broker-1", ps.promoted[0].newPrimaryID)
}

func TestRunOnce_UnhealthyPrimaryNoHealthyReplica_NoPromotion(t *testing.T) {
	bs := &fakeBrokerStore{
		staleBrokerIDs: []string{"broker-0"},
		brokers: map[string]models.BrokerNode{
			// broker-1 is also unhealthy.
			"broker-1": {ID: "broker-1", Status: "unhealthy"},
		},
	}
	ps := &fakePartitionStore{
		partitionsByBroker: map[string][]models.PartitionAssignment{
			"broker-0": {
				{QueueID: "q1", PartitionIndex: 0, PrimaryBrokerID: "broker-0", ReplicaBrokerIDs: []string{"broker-1"}},
			},
		},
	}
	c := newTestChecker(bs, ps)

	c.runOnce(context.Background(), 15*time.Second)

	assert.Empty(t, ps.promoted, "cannot promote when all replicas are also unhealthy")
}

func TestRunOnce_UnhealthyPrimaryNoReplicas_NoPromotion(t *testing.T) {
	bs := &fakeBrokerStore{
		staleBrokerIDs: []string{"broker-0"},
		brokers:        map[string]models.BrokerNode{},
	}
	ps := &fakePartitionStore{
		partitionsByBroker: map[string][]models.PartitionAssignment{
			"broker-0": {
				// replication factor 1 — no replicas configured.
				{QueueID: "q1", PartitionIndex: 0, PrimaryBrokerID: "broker-0", ReplicaBrokerIDs: []string{}},
			},
		},
	}
	c := newTestChecker(bs, ps)

	c.runOnce(context.Background(), 15*time.Second)

	assert.Empty(t, ps.promoted)
}

func TestRunOnce_PromoteFirstHealthyAmongMultipleReplicas(t *testing.T) {
	// broker-1 is unhealthy, broker-2 is healthy — should promote broker-2.
	bs := &fakeBrokerStore{
		staleBrokerIDs: []string{"broker-0"},
		brokers: map[string]models.BrokerNode{
			"broker-1": {ID: "broker-1", Status: "unhealthy"},
			"broker-2": {ID: "broker-2", Status: "healthy"},
		},
	}
	ps := &fakePartitionStore{
		partitionsByBroker: map[string][]models.PartitionAssignment{
			"broker-0": {
				{QueueID: "q1", PartitionIndex: 0, PrimaryBrokerID: "broker-0",
					ReplicaBrokerIDs: []string{"broker-1", "broker-2"}},
			},
		},
	}
	c := newTestChecker(bs, ps)

	c.runOnce(context.Background(), 15*time.Second)

	require.Len(t, ps.promoted, 1)
	assert.Equal(t, "broker-2", ps.promoted[0].newPrimaryID)
}
