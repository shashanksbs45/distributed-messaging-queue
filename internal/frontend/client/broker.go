package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// BrokerReadResponse is the JSON body returned by the broker's read endpoint.
type BrokerReadResponse struct {
	Messages   []models.Message `json:"messages"`
	NextOffset int64            `json:"next_offset"`
}

// BrokerAppendRequest is the JSON body sent to a broker's append endpoint.
// Payload must be base64-encoded; the broker decodes it before writing to the
// log.  This mirrors the appendRequest type in internal/broker/handler.
type BrokerAppendRequest struct {
	Payload    string            `json:"payload"`
	Key        string            `json:"key,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// BrokerAppendResponse is the JSON body returned by a successful broker append.
type BrokerAppendResponse struct {
	Offset    int64  `json:"offset"`
	MessageID string `json:"message_id"`
}

// BrokerClient forwards produce requests to broker nodes.
// A single BrokerClient is shared across all requests; the underlying
// http.Client handles connection pooling.
type BrokerClient struct {
	httpClient *http.Client
}

// NewBrokerClient creates a BrokerClient with sensible timeouts.
func NewBrokerClient() *BrokerClient {
	return &BrokerClient{
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// Append forwards a produce request to the given broker and partition.
// brokerAddr is a full base URL, e.g. "http://broker-0:8081".
// Returns the broker's offset and message ID on success.
func (c *BrokerClient) Append(
	ctx context.Context,
	brokerAddr, queue string,
	partitionIdx int,
	req BrokerAppendRequest,
) (BrokerAppendResponse, error) {
	url := fmt.Sprintf("%s/internal/v1/partitions/%s/%d/messages",
		brokerAddr, queue, partitionIdx)

	body, err := json.Marshal(req)
	if err != nil {
		return BrokerAppendResponse{}, fmt.Errorf("marshal broker request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return BrokerAppendResponse{}, fmt.Errorf("build broker request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return BrokerAppendResponse{}, fmt.Errorf("broker append: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		// Decode the error body for a better diagnostic, but don't fail
		// hard if it's unreadable.
		var errBody struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		return BrokerAppendResponse{}, fmt.Errorf("broker returned HTTP %d: %s", resp.StatusCode, errBody.Message)
	}

	var appendResp BrokerAppendResponse
	if err := json.NewDecoder(resp.Body).Decode(&appendResp); err != nil {
		return BrokerAppendResponse{}, fmt.Errorf("decode broker response: %w", err)
	}
	return appendResp, nil
}

// Read fetches a batch of messages from a broker partition.
// brokerAddr is a full base URL, e.g. "http://broker-0:8081".
// fromOffset is the first offset to return; maxCount caps the batch size.
func (c *BrokerClient) Read(
	ctx context.Context,
	brokerAddr, queue string,
	partitionIdx int,
	fromOffset int64,
	maxCount int,
) (BrokerReadResponse, error) {
	url := fmt.Sprintf("%s/internal/v1/partitions/%s/%d/messages?from_offset=%d&max=%d",
		brokerAddr, queue, partitionIdx, fromOffset, maxCount)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return BrokerReadResponse{}, fmt.Errorf("build broker read request: %w", err)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return BrokerReadResponse{}, fmt.Errorf("broker read: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		var errBody struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		return BrokerReadResponse{}, fmt.Errorf("broker returned HTTP %d: %s", resp.StatusCode, errBody.Message)
	}

	var readResp BrokerReadResponse
	if err := json.NewDecoder(resp.Body).Decode(&readResp); err != nil {
		return BrokerReadResponse{}, fmt.Errorf("decode broker read response: %w", err)
	}
	return readResp, nil
}
