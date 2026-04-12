package config

import (
	"os"
	"strconv"
)

// FrontendConfig holds configuration for the Frontend Service.
type FrontendConfig struct {
	// Address this frontend instance listens on (FRONTEND_ADDR).
	Addr string

	// URL of the Metadata Service (METADATA_SERVICE_ADDR).
	MetadataServiceAddr string

	// How long to cache broker routing info before re-fetching, in seconds (METADATA_CACHE_TTL_SECONDS).
	MetadataCacheTTLSeconds int

	// Log level: debug | info | warn | error (LOG_LEVEL).
	LogLevel string
}

// MetadataConfig holds configuration for the Metadata Service.
type MetadataConfig struct {
	// Address this metadata service instance listens on (METADATA_ADDR).
	Addr string

	// PostgreSQL connection string (DB_DSN).
	DBDSN string

	// How often to check broker heartbeats, in seconds (HEARTBEAT_CHECK_INTERVAL_SECONDS).
	HeartbeatCheckIntervalSeconds int

	// Number of missed heartbeats before a broker is marked unhealthy (HEARTBEAT_MISS_THRESHOLD).
	HeartbeatMissThreshold int

	// Replication model: primary-secondary | cluster (REPLICATION_MODEL).
	ReplicationModel string

	// Log level: debug | info | warn | error (LOG_LEVEL).
	LogLevel string
}

// BrokerConfig holds configuration for a Broker Node.
type BrokerConfig struct {
	// Unique identifier for this broker within the cluster (BROKER_ID).
	BrokerID string

	// Address this broker listens on (BROKER_ADDR).
	Addr string

	// Directory where message log segments are stored (DATA_DIR).
	DataDir string

	// Maximum size of a single log segment file before rotation, in bytes (LOG_SEGMENT_MAX_BYTES).
	LogSegmentMaxBytes int64

	// Whether to fsync log writes before ACK-ing: sync | async (LOG_SYNC_MODE).
	LogSyncMode string

	// Byte interval between sparse index entries per segment (LOG_INDEX_INTERVAL_BYTES).
	// 0 = dense (one entry per record). Default 4096 keeps index memory bounded
	// while limiting forward-scan distance to roughly one interval per read.
	LogIndexIntervalBytes int64

	// URL of the Metadata Service for heartbeat registration (METADATA_SERVICE_ADDR).
	MetadataServiceAddr string

	// How often this broker sends a heartbeat to the Metadata Service, in seconds (HEARTBEAT_INTERVAL_SECONDS).
	HeartbeatIntervalSeconds int

	// Log level: debug | info | warn | error (LOG_LEVEL).
	LogLevel string
}

// LoadFrontend reads environment variables and returns a FrontendConfig.
// Unset variables fall back to the documented defaults.
func LoadFrontend() FrontendConfig {
	return FrontendConfig{
		Addr:                    getEnv("FRONTEND_ADDR", "0.0.0.0:8080"),
		MetadataServiceAddr:     getEnv("METADATA_SERVICE_ADDR", "http://localhost:8090"),
		MetadataCacheTTLSeconds: getEnvInt("METADATA_CACHE_TTL_SECONDS", 10),
		LogLevel:                getEnv("LOG_LEVEL", "info"),
	}
}

// LoadMetadata reads environment variables and returns a MetadataConfig.
func LoadMetadata() MetadataConfig {
	return MetadataConfig{
		Addr:                          getEnv("METADATA_ADDR", "0.0.0.0:8090"),
		DBDSN:                         getEnv("DB_DSN", "postgres://dmq:secret@localhost:5432/dmq?sslmode=disable"),
		HeartbeatCheckIntervalSeconds: getEnvInt("HEARTBEAT_CHECK_INTERVAL_SECONDS", 5),
		HeartbeatMissThreshold:        getEnvInt("HEARTBEAT_MISS_THRESHOLD", 3),
		ReplicationModel:              getEnv("REPLICATION_MODEL", "primary-secondary"),
		LogLevel:                      getEnv("LOG_LEVEL", "info"),
	}
}

// LoadBroker reads environment variables and returns a BrokerConfig.
func LoadBroker() BrokerConfig {
	return BrokerConfig{
		BrokerID:                 getEnv("BROKER_ID", "broker-0"),
		Addr:                     getEnv("BROKER_ADDR", "0.0.0.0:8081"),
		DataDir:                  getEnv("DATA_DIR", "/var/data/dmq/broker-0"),
		LogSegmentMaxBytes:       getEnvInt64("LOG_SEGMENT_MAX_BYTES", 67108864), // 64 MB
		LogSyncMode:              getEnv("LOG_SYNC_MODE", "sync"),
		LogIndexIntervalBytes:    getEnvInt64("LOG_INDEX_INTERVAL_BYTES", 4096),
		MetadataServiceAddr:      getEnv("METADATA_SERVICE_ADDR", "http://localhost:8090"),
		HeartbeatIntervalSeconds: getEnvInt("HEARTBEAT_INTERVAL_SECONDS", 5),
		LogLevel:                 getEnv("LOG_LEVEL", "info"),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func getEnvInt64(key string, fallback int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return fallback
}
