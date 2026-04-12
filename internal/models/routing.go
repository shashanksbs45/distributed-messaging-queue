package models

// PartitionRouting is returned by the Metadata Service routing API.
// It contains resolved broker HTTP addresses (not IDs) for a single partition
// so the Frontend Service can forward requests without a second lookup.
type PartitionRouting struct {
	PartitionIndex     int      `json:"partition_index"`
	PrimaryBrokerAddr  string   `json:"primary_broker_addr"`
	ReplicaBrokerAddrs []string `json:"replica_broker_addrs"`
}
