package assignment

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// brokers returns a slice of n fake healthy BrokerNode values for testing.
func brokers(n int) []models.BrokerNode {
	ids := []string{"broker-0", "broker-1", "broker-2", "broker-3", "broker-4"}
	addrs := []string{
		"http://broker-0:8081", "http://broker-1:8081",
		"http://broker-2:8081", "http://broker-3:8081", "http://broker-4:8081",
	}
	out := make([]models.BrokerNode, n)
	for i := range n {
		out[i] = models.BrokerNode{ID: ids[i], Address: addrs[i], Status: "healthy"}
	}
	return out
}

func TestAssign_PartitionCount(t *testing.T) {
	assignments, err := Assign("queue-id-1", 3, 1, brokers(3))
	require.NoError(t, err)
	assert.Len(t, assignments, 3, "one assignment per partition")
}

func TestAssign_PartitionIndexesAreSequential(t *testing.T) {
	assignments, err := Assign("queue-id-1", 4, 1, brokers(3))
	require.NoError(t, err)
	for i, a := range assignments {
		assert.Equal(t, i, a.PartitionIndex)
	}
}

func TestAssign_QueueIDPropagated(t *testing.T) {
	assignments, err := Assign("my-queue-id", 2, 1, brokers(2))
	require.NoError(t, err)
	for _, a := range assignments {
		assert.Equal(t, "my-queue-id", a.QueueID)
	}
}

func TestAssign_ReplicationFactor1_NoReplicas(t *testing.T) {
	assignments, err := Assign("q", 3, 1, brokers(3))
	require.NoError(t, err)
	for _, a := range assignments {
		assert.Empty(t, a.ReplicaBrokerIDs, "replication factor 1 means no replicas")
	}
}

func TestAssign_ReplicationFactor2_OneReplica(t *testing.T) {
	bs := brokers(3)
	assignments, err := Assign("q", 3, 2, bs)
	require.NoError(t, err)

	for _, a := range assignments {
		require.Len(t, a.ReplicaBrokerIDs, 1, "replication factor 2 → 1 replica")
		// Primary and replica must be distinct brokers.
		assert.NotEqual(t, a.PrimaryBrokerID, a.ReplicaBrokerIDs[0])
	}
}

func TestAssign_PrimaryAndReplicasAreDistinct(t *testing.T) {
	bs := brokers(4)
	assignments, err := Assign("q", 4, 3, bs)
	require.NoError(t, err)

	for _, a := range assignments {
		seen := map[string]bool{a.PrimaryBrokerID: true}
		for _, r := range a.ReplicaBrokerIDs {
			assert.False(t, seen[r], "replica %q duplicates another broker in the same assignment", r)
			seen[r] = true
		}
	}
}

func TestAssign_RoundRobinDistribution(t *testing.T) {
	// With 3 brokers and 3 partitions (RF=1), each broker should be primary
	// for exactly one partition.
	bs := brokers(3)
	assignments, err := Assign("q", 3, 1, bs)
	require.NoError(t, err)

	primaryCount := map[string]int{}
	for _, a := range assignments {
		primaryCount[a.PrimaryBrokerID]++
	}
	for _, b := range bs {
		assert.Equal(t, 1, primaryCount[b.ID],
			"broker %s should be primary for exactly 1 partition", b.ID)
	}
}

func TestAssign_NotEnoughBrokers(t *testing.T) {
	// Replication factor 3 but only 2 brokers — must error.
	_, err := Assign("q", 2, 3, brokers(2))
	require.Error(t, err)
}

func TestAssign_NoBrokers(t *testing.T) {
	_, err := Assign("q", 1, 1, nil)
	require.Error(t, err)
}
