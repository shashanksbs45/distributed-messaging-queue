//go:build integration

package handler_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/broker/handler"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/config"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/logging"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// newIntegrationServer starts a real HTTP server on a random port and returns
// it together with an HTTP client pointed at it. The server is shut down when
// the test finishes.
func newIntegrationServer(t *testing.T) *httptest.Server {
	t.Helper()
	gin.SetMode(gin.TestMode)

	cfg := config.BrokerConfig{
		BrokerID:           "integration-broker",
		DataDir:            t.TempDir(),
		LogSegmentMaxBytes: 64 * 1024 * 1024,
		LogSyncMode:        "async",
	}
	h := handler.NewBrokerHandler(cfg, logging.New("error"))
	r := gin.New()
	h.RegisterRoutes(r)

	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	return srv
}

// postMessage sends a publish request to the server and returns the decoded
// response body along with the HTTP status code.
func postMessage(t *testing.T, client *http.Client, base, queue string, partition int,
	rawPayload []byte, key string, attrs map[string]string,
) (status int, offset int64, messageID string) {
	t.Helper()

	body, err := json.Marshal(map[string]interface{}{
		"payload":    base64.StdEncoding.EncodeToString(rawPayload),
		"key":        key,
		"attributes": attrs,
	})
	require.NoError(t, err)

	url := fmt.Sprintf("%s/internal/v1/partitions/%s/%d/messages", base, queue, partition)
	resp, err := client.Post(url, "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	defer resp.Body.Close()

	status = resp.StatusCode
	if status == http.StatusCreated {
		var result struct {
			Offset    int64  `json:"offset"`
			MessageID string `json:"message_id"`
		}
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		return status, result.Offset, result.MessageID
	}
	return status, 0, ""
}

// ---------------------------------------------------------------------------

func TestIntegration_PublishAndConsume(t *testing.T) {
	srv := newIntegrationServer(t)
	client := srv.Client()

	// --- publish first message ---
	status, offset, msgID := postMessage(t, client, srv.URL, "orders", 0,
		[]byte("hello world"), "k1", map[string]string{})
	assert.Equal(t, http.StatusCreated, status)
	assert.Equal(t, int64(0), offset, "first message must land at offset 0")
	assert.NotEmpty(t, msgID)

	// --- publish second message ---
	status, offset, _ = postMessage(t, client, srv.URL, "orders", 0,
		[]byte("second message"), "k2", map[string]string{})
	assert.Equal(t, http.StatusCreated, status)
	assert.Equal(t, int64(1), offset, "second message must land at offset 1")

	// --- consume both messages ---
	readURL := srv.URL + "/internal/v1/partitions/orders/0/messages?from_offset=0&max=10"
	resp, err := client.Get(readURL)
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var result struct {
		Messages   []models.Message `json:"messages"`
		NextOffset int64            `json:"next_offset"`
	}
	require.NoError(t, json.Unmarshal(raw, &result))

	require.Len(t, result.Messages, 2, "expected 2 messages")
	assert.Equal(t, int64(2), result.NextOffset)

	// models.Message.Payload is []byte; Go's JSON unmarshaler decodes the
	// base64 wire representation back to raw bytes automatically.
	assert.Equal(t, []byte("hello world"), result.Messages[0].Payload)
	assert.Equal(t, []byte("second message"), result.Messages[1].Payload)
}

func TestIntegration_Health(t *testing.T) {
	srv := newIntegrationServer(t)

	resp, err := srv.Client().Get(srv.URL + "/health")
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)

	var body map[string]string
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.Equal(t, "ok", body["status"])
	assert.Equal(t, "integration-broker", body["broker_id"])
}
