package handler_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/broker/handler"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/config"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/logging"
)

func init() {
	gin.SetMode(gin.TestMode)
}

// newTestRouter builds a fully wired Gin engine for broker handler tests.
// Each call gets its own isolated data directory via t.TempDir().
func newTestRouter(t *testing.T) *gin.Engine {
	t.Helper()
	cfg := config.BrokerConfig{
		BrokerID:           "test-broker",
		DataDir:            t.TempDir(),
		LogSegmentMaxBytes: 64 * 1024 * 1024, // 64 MB — won't rotate during tests
		LogSyncMode:        "async",           // faster for tests
	}
	h := handler.NewBrokerHandler(cfg, logging.New("error"))
	r := gin.New()
	h.RegisterRoutes(r)
	return r
}

// appendPayload POSTs a base64-encoded message to the given queue/partition
// and returns the response recorder.
func appendPayload(t *testing.T, r *gin.Engine, queue string, partition int, rawPayload []byte) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(map[string]interface{}{
		"payload": base64.StdEncoding.EncodeToString(rawPayload),
	})
	require.NoError(t, err)

	url := fmt.Sprintf("/internal/v1/partitions/%s/%d/messages", queue, partition)
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	return w
}

// ---------------------------------------------------------------------------

func TestAppendMessage_ValidBody(t *testing.T) {
	r := newTestRouter(t)

	w := appendPayload(t, r, "orders", 0, []byte("hello world"))

	assert.Equal(t, http.StatusCreated, w.Code)

	var resp map[string]interface{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, float64(0), resp["offset"], "first message must be at offset 0")
	assert.NotEmpty(t, resp["message_id"], "message_id must be populated")
}

func TestAppendMessage_InvalidBase64(t *testing.T) {
	r := newTestRouter(t)

	// "!!!" contains characters outside the base64 alphabet.
	body, _ := json.Marshal(map[string]string{"payload": "!!!"})
	w := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/v1/partitions/orders/0/messages",
		bytes.NewReader(body),
	)
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)

	var resp map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "INVALID_PAYLOAD", resp["code"])
}

func TestReadMessages_AfterAppends(t *testing.T) {
	r := newTestRouter(t)

	// Append 3 messages to the same queue/partition.
	payloads := [][]byte{[]byte("alpha"), []byte("beta"), []byte("gamma")}
	for i, p := range payloads {
		w := appendPayload(t, r, "events", 0, p)
		require.Equal(t, http.StatusCreated, w.Code, "append %d failed: %s", i, w.Body.String())
	}

	// Read from offset 0.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodGet,
		"/internal/v1/partitions/events/0/messages?from_offset=0&max=10",
		nil,
	)
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var resp struct {
		Messages   []json.RawMessage `json:"messages"`
		NextOffset int64             `json:"next_offset"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Len(t, resp.Messages, 3, "expected exactly 3 messages")
	assert.Equal(t, int64(3), resp.NextOffset, "next_offset must be last_offset+1")
}

func TestHealthCheck(t *testing.T) {
	r := newTestRouter(t)

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "ok", resp["status"])
	assert.Equal(t, "test-broker", resp["broker_id"])
}
