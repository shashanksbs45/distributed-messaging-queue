package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/frontend/client"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/logging"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// ---- fakes -------------------------------------------------------------------

type fakeRouter struct {
	partitions []models.PartitionRouting
	err        error
	invalidated []string
}

func (f *fakeRouter) GetRouting(_ context.Context, _ string) ([]models.PartitionRouting, error) {
	return f.partitions, f.err
}

func (f *fakeRouter) InvalidateRouting(queueName string) {
	f.invalidated = append(f.invalidated, queueName)
}

type fakeBroker struct {
	resp client.BrokerAppendResponse
	err  error
	// captured args for assertion
	lastBrokerAddr string
	lastQueue      string
	lastPartition  int
}

func (f *fakeBroker) Append(_ context.Context, brokerAddr, queue string, partitionIdx int,
	_ client.BrokerAppendRequest) (client.BrokerAppendResponse, error) {
	f.lastBrokerAddr = brokerAddr
	f.lastQueue = queue
	f.lastPartition = partitionIdx
	return f.resp, f.err
}

// ---- helpers -----------------------------------------------------------------

func newTestRouter(routing RoutingResolver, broker BrokerAppender) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	h := NewProduceHandler(routing, broker, logging.New("error"))
	h.RegisterRoutes(r.Group("/api/v1"))
	return r
}

func doPost(r *gin.Engine, path string, body any) *httptest.ResponseRecorder {
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func singlePartitionRouter(addr string) *fakeRouter {
	return &fakeRouter{
		partitions: []models.PartitionRouting{
			{PartitionIndex: 0, PrimaryBrokerAddr: addr, ReplicaBrokerAddrs: []string{}},
		},
	}
}

// ---- tests -------------------------------------------------------------------

func TestProduce_Success(t *testing.T) {
	routing := singlePartitionRouter("http://broker-0:8081")
	broker := &fakeBroker{resp: client.BrokerAppendResponse{Offset: 7, MessageID: "msg-id-1"}}

	w := doPost(newTestRouter(routing, broker), "/api/v1/queues/orders/messages",
		map[string]any{"payload": "aGVsbG8="})

	require.Equal(t, http.StatusCreated, w.Code)

	var resp produceResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "orders", resp.QueueName)
	assert.Equal(t, int64(7), resp.Offset)
	assert.Equal(t, "msg-id-1", resp.MessageID)
	assert.Equal(t, 0, resp.Partition)

	// Verify broker received correct args.
	assert.Equal(t, "http://broker-0:8081", broker.lastBrokerAddr)
	assert.Equal(t, "orders", broker.lastQueue)
}

func TestProduce_MissingPayload(t *testing.T) {
	routing := singlePartitionRouter("http://broker-0:8081")
	broker := &fakeBroker{}

	w := doPost(newTestRouter(routing, broker), "/api/v1/queues/orders/messages",
		map[string]any{"key": "k1"}) // payload absent

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestProduce_QueueNotFound(t *testing.T) {
	routing := &fakeRouter{err: client.ErrQueueNotFound}
	broker := &fakeBroker{}

	w := doPost(newTestRouter(routing, broker), "/api/v1/queues/ghost/messages",
		map[string]any{"payload": "aGVsbG8="})

	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestProduce_NoHealthyBroker(t *testing.T) {
	routing := &fakeRouter{err: client.ErrNoHealthyBroker}
	broker := &fakeBroker{}

	w := doPost(newTestRouter(routing, broker), "/api/v1/queues/orders/messages",
		map[string]any{"payload": "aGVsbG8="})

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestProduce_BrokerError_Returns502AndInvalidatesCache(t *testing.T) {
	routing := singlePartitionRouter("http://broker-0:8081")
	broker := &fakeBroker{err: assert.AnError}

	w := doPost(newTestRouter(routing, broker), "/api/v1/queues/orders/messages",
		map[string]any{"payload": "aGVsbG8="})

	assert.Equal(t, http.StatusBadGateway, w.Code)
	// Cache must be invalidated so the next request re-fetches routing.
	assert.Contains(t, routing.invalidated, "orders")
}

func TestProduce_KeyRoutesToConsistentPartition(t *testing.T) {
	// Two partitions; same key must always select the same one.
	routing := &fakeRouter{
		partitions: []models.PartitionRouting{
			{PartitionIndex: 0, PrimaryBrokerAddr: "http://broker-0:8081"},
			{PartitionIndex: 1, PrimaryBrokerAddr: "http://broker-1:8081"},
		},
	}
	broker := &fakeBroker{resp: client.BrokerAppendResponse{Offset: 1, MessageID: "id"}}

	r := newTestRouter(routing, broker)

	doPost(r, "/api/v1/queues/orders/messages",
		map[string]any{"payload": "aGVsbG8=", "key": "user-42"})
	first := broker.lastPartition

	doPost(r, "/api/v1/queues/orders/messages",
		map[string]any{"payload": "d29ybGQ=", "key": "user-42"})
	second := broker.lastPartition

	assert.Equal(t, first, second, "same key must always route to the same partition")
}

// ---- unit tests for selectPartition -----------------------------------------

func TestSelectPartition_EmptyKey_InRange(t *testing.T) {
	for range 100 {
		idx := selectPartition("", 4)
		assert.GreaterOrEqual(t, idx, 0)
		assert.Less(t, idx, 4)
	}
}

func TestSelectPartition_KeyIsDeterministic(t *testing.T) {
	a := selectPartition("order-1", 8)
	b := selectPartition("order-1", 8)
	assert.Equal(t, a, b)
}

func TestSelectPartition_DifferentKeysDifferentPartitions(t *testing.T) {
	// With 8 partitions, two different keys should not always collide.
	seen := map[int]bool{}
	for i := range 20 {
		key := "key-" + string(rune('a'+i))
		seen[selectPartition(key, 8)] = true
	}
	assert.Greater(t, len(seen), 1, "different keys should spread across partitions")
}
