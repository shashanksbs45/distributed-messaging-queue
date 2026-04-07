package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// Sentinel errors returned by RoutingCache so callers can map them directly
// to HTTP status codes without inspecting error strings.
var (
	ErrQueueNotFound    = errors.New("queue not found")
	ErrNoHealthyBroker  = errors.New("no healthy broker available")
)

// RoutingCache fetches and caches the partition→broker routing table from the
// Metadata Service.  A short TTL (configured via METADATA_CACHE_TTL_SECONDS)
// lets the Frontend Service avoid calling the Metadata Service on every
// produce/consume request while still picking up broker changes quickly.
//
// The cache is intentionally simple: per-queue entries are evicted by TTL or
// explicit invalidation.  There is no background refresh goroutine.
type RoutingCache struct {
	metadataAddr string
	ttl          time.Duration
	httpClient   *http.Client

	mu    sync.RWMutex
	cache map[string]cachedRouting
}

type cachedRouting struct {
	partitions []models.PartitionRouting
	expiresAt  time.Time
}

// metadataRoutingResponse mirrors the JSON body returned by the Metadata
// Service's GET /internal/v1/queues/{name}/routing endpoint.
type metadataRoutingResponse struct {
	Partitions []models.PartitionRouting `json:"partitions"`
}

// metadataErrorResponse mirrors the standard error envelope from the Metadata
// Service so we can map specific error codes to sentinel errors.
type metadataErrorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// NewRoutingCache creates a RoutingCache that fetches from metadataAddr using
// the given TTL for cache entries.
func NewRoutingCache(metadataAddr string, ttl time.Duration) *RoutingCache {
	return &RoutingCache{
		metadataAddr: metadataAddr,
		ttl:          ttl,
		httpClient:   &http.Client{Timeout: 5 * time.Second},
		cache:        make(map[string]cachedRouting),
	}
}

// GetRouting returns the partition routing table for the named queue.
// Results are served from cache when the entry is still within its TTL;
// otherwise the Metadata Service is called and the result is cached.
//
// Returns ErrQueueNotFound (404) or ErrNoHealthyBroker (503) when the
// Metadata Service reports those conditions.
func (c *RoutingCache) GetRouting(ctx context.Context, queueName string) ([]models.PartitionRouting, error) {
	// Fast path: valid cache hit.
	c.mu.RLock()
	entry, ok := c.cache[queueName]
	c.mu.RUnlock()
	if ok && time.Now().Before(entry.expiresAt) {
		return entry.partitions, nil
	}

	// Slow path: fetch from Metadata Service and cache the result.
	partitions, err := c.fetchRouting(ctx, queueName)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	c.cache[queueName] = cachedRouting{
		partitions: partitions,
		expiresAt:  time.Now().Add(c.ttl),
	}
	c.mu.Unlock()

	return partitions, nil
}

// InvalidateRouting removes a queue's routing entry from the cache, forcing
// the next call to re-fetch from the Metadata Service.  Called after a broker
// returns an unexpected error that may indicate it is no longer the primary.
func (c *RoutingCache) InvalidateRouting(queueName string) {
	c.mu.Lock()
	delete(c.cache, queueName)
	c.mu.Unlock()
}

// fetchRouting calls GET /internal/v1/queues/{name}/routing on the Metadata
// Service and decodes the response.
func (c *RoutingCache) fetchRouting(ctx context.Context, queueName string) ([]models.PartitionRouting, error) {
	url := fmt.Sprintf("%s/internal/v1/queues/%s/routing", c.metadataAddr, queueName)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("build routing request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch routing: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		var body metadataRoutingResponse
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("decode routing response: %w", err)
		}
		return body.Partitions, nil

	case http.StatusNotFound:
		return nil, ErrQueueNotFound

	case http.StatusServiceUnavailable:
		return nil, ErrNoHealthyBroker

	default:
		var errBody metadataErrorResponse
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		return nil, fmt.Errorf("metadata service error (HTTP %d): %s", resp.StatusCode, errBody.Message)
	}
}
