package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// Sentinel errors returned by RoutingCache and MetadataClient so callers can
// map them directly to HTTP status codes without inspecting error strings.
var (
	ErrQueueNotFound     = errors.New("queue not found")
	ErrNoHealthyBroker   = errors.New("no healthy broker available")
	ErrQueueAlreadyExists = errors.New("queue already exists")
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

// CreateQueueRequest is the JSON body sent to the Metadata Service to create
// a new queue.
type CreateQueueRequest struct {
	Name                string `json:"name"`
	PartitionCount      int    `json:"partition_count"`
	ReplicationFactor   int    `json:"replication_factor"`
	RetentionTTLSeconds int    `json:"retention_ttl_seconds,omitempty"`
	DLQName             string `json:"dlq_name,omitempty"`
}

// MetadataClient calls the Metadata Service internal API on behalf of the
// Frontend Service. It handles queue lifecycle operations and consumer-group
// offset management. For broker routing, use RoutingCache instead.
type MetadataClient struct {
	addr       string
	httpClient *http.Client
}

// NewMetadataClient creates a MetadataClient that talks to metadataAddr.
func NewMetadataClient(metadataAddr string) *MetadataClient {
	return &MetadataClient{
		addr:       metadataAddr,
		httpClient: &http.Client{Timeout: 5 * time.Second},
	}
}

// CreateQueue calls POST /internal/v1/queues on the Metadata Service.
// Returns ErrQueueAlreadyExists on HTTP 409.
func (c *MetadataClient) CreateQueue(ctx context.Context, req CreateQueueRequest) (models.Queue, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return models.Queue{}, fmt.Errorf("marshal create queue request: %w", err)
	}

	url := fmt.Sprintf("%s/internal/v1/queues", c.addr)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return models.Queue{}, fmt.Errorf("build create queue request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return models.Queue{}, fmt.Errorf("create queue: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusCreated:
		var q models.Queue
		if err := json.NewDecoder(resp.Body).Decode(&q); err != nil {
			return models.Queue{}, fmt.Errorf("decode create queue response: %w", err)
		}
		return q, nil
	case http.StatusConflict:
		return models.Queue{}, ErrQueueAlreadyExists
	default:
		var errBody metadataErrorResponse
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		return models.Queue{}, fmt.Errorf("metadata service error (HTTP %d): %s", resp.StatusCode, errBody.Message)
	}
}

// ListQueues calls GET /internal/v1/queues on the Metadata Service and returns
// all known queues.
func (c *MetadataClient) ListQueues(ctx context.Context) ([]models.Queue, error) {
	url := fmt.Sprintf("%s/internal/v1/queues", c.addr)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("build list queues request: %w", err)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("list queues: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		var errBody metadataErrorResponse
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		return nil, fmt.Errorf("metadata service error (HTTP %d): %s", resp.StatusCode, errBody.Message)
	}

	var body struct {
		Queues []models.Queue `json:"queues"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("decode list queues response: %w", err)
	}
	return body.Queues, nil
}

// DeleteQueue calls DELETE /internal/v1/queues/{name} on the Metadata Service.
// Returns ErrQueueNotFound on HTTP 404.
func (c *MetadataClient) DeleteQueue(ctx context.Context, name string) error {
	url := fmt.Sprintf("%s/internal/v1/queues/%s", c.addr, name)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return fmt.Errorf("build delete queue request: %w", err)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("delete queue: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusNotFound:
		return ErrQueueNotFound
	default:
		var errBody metadataErrorResponse
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		return fmt.Errorf("metadata service error (HTTP %d): %s", resp.StatusCode, errBody.Message)
	}
}

// GetOffset calls GET /internal/v1/offsets/{queue}/{group}?partition=N on the
// Metadata Service and returns the committed offset (0 if never committed).
func (c *MetadataClient) GetOffset(ctx context.Context, queue, group string, partition int) (int64, error) {
	url := fmt.Sprintf("%s/internal/v1/offsets/%s/%s?partition=%d", c.addr, queue, group, partition)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, fmt.Errorf("build get offset request: %w", err)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return 0, fmt.Errorf("get offset: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		var errBody metadataErrorResponse
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		return 0, fmt.Errorf("metadata service error (HTTP %d): %s", resp.StatusCode, errBody.Message)
	}

	var body struct {
		CommittedOffset int64 `json:"committed_offset"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, fmt.Errorf("decode get offset response: %w", err)
	}
	return body.CommittedOffset, nil
}

// CommitOffset calls POST /internal/v1/offsets/{queue}/{group} on the Metadata
// Service to advance the consumer group's committed offset.
func (c *MetadataClient) CommitOffset(ctx context.Context, queue, group string, partition int, offset int64) error {
	body, err := json.Marshal(struct {
		PartitionIndex int   `json:"partition_index"`
		Offset         int64 `json:"offset"`
	}{PartitionIndex: partition, Offset: offset})
	if err != nil {
		return fmt.Errorf("marshal commit offset request: %w", err)
	}

	url := fmt.Sprintf("%s/internal/v1/offsets/%s/%s", c.addr, queue, group)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build commit offset request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("commit offset: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		var errBody metadataErrorResponse
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		return fmt.Errorf("metadata service error (HTTP %d): %s", resp.StatusCode, errBody.Message)
	}
	return nil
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
