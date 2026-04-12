package handler

import (
	"context"
	"errors"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/frontend/client"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// RoutingResolver resolves the partition→broker routing table for a queue.
// Implemented by client.RoutingCache; the interface keeps the handler testable.
type RoutingResolver interface {
	GetRouting(ctx context.Context, queueName string) ([]models.PartitionRouting, error)
	InvalidateRouting(queueName string)
}

// BrokerAppender forwards a single produce request to a broker node.
// Implemented by client.BrokerClient.
type BrokerAppender interface {
	Append(ctx context.Context, brokerAddr, queue string, partitionIdx int,
		req client.BrokerAppendRequest) (client.BrokerAppendResponse, error)
}

// ProduceHandler handles POST /api/v1/queues/:name/messages.
// It resolves the target broker via the routing cache, selects a partition,
// and forwards the message to the broker's append endpoint.
type ProduceHandler struct {
	routing RoutingResolver
	broker  BrokerAppender
	logger  *slog.Logger
}

// NewProduceHandler creates a ProduceHandler.
func NewProduceHandler(routing RoutingResolver, broker BrokerAppender, logger *slog.Logger) *ProduceHandler {
	return &ProduceHandler{routing: routing, broker: broker, logger: logger}
}

// RegisterRoutes attaches the handler to the provided router group.
// Expected base group: /api/v1
func (h *ProduceHandler) RegisterRoutes(rg *gin.RouterGroup) {
	rg.POST("/queues/:name/messages", h.Produce)
}

// produceRequest is the JSON body for POST /api/v1/queues/:name/messages.
type produceRequest struct {
	// Payload is the raw message body, base64-encoded (FR-011).
	// The frontend passes it through as-is to the broker.
	Payload string `json:"payload" binding:"required"`

	// Key is an optional producer-supplied routing key.
	// When present, it is hashed to pin the message to a consistent partition
	// so all messages with the same key land on the same partition (FR-012).
	Key string `json:"key"`

	// Attributes are optional producer-supplied key-value pairs (FR-012).
	Attributes map[string]string `json:"attributes"`
}

// produceResponse is returned on a successful publish (HTTP 201).
type produceResponse struct {
	QueueName  string `json:"queue"`
	Partition  int    `json:"partition"`
	Offset     int64  `json:"offset"`
	MessageID  string `json:"message_id"`
}

// errorResponse is the standard error envelope for non-2xx responses.
type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Produce handles POST /api/v1/queues/:name/messages.
//
// Steps:
//  1. Validate the request body.
//  2. Fetch the partition routing table from the cache (or Metadata Service).
//  3. Select a partition — hashed from key when provided, random otherwise.
//  4. Forward the message to the selected partition's primary broker.
//  5. Return the assigned offset and message ID to the producer.
func (h *ProduceHandler) Produce(c *gin.Context) {
	queueName := c.Param("name")
	ctx := c.Request.Context()

	var req produceRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_REQUEST",
			Message: err.Error(),
		})
		return
	}

	// Resolve broker routing for this queue.
	partitions, err := h.routing.GetRouting(ctx, queueName)
	if err != nil {
		switch {
		case errors.Is(err, client.ErrQueueNotFound):
			c.JSON(http.StatusNotFound, errorResponse{
				Code:    "QUEUE_NOT_FOUND",
				Message: "queue does not exist",
			})
		case errors.Is(err, client.ErrNoHealthyBroker):
			c.JSON(http.StatusServiceUnavailable, errorResponse{
				Code:    "NO_HEALTHY_BROKER",
				Message: "no healthy broker available for this queue",
			})
		default:
			h.logger.ErrorContext(ctx, "routing lookup failed",
				"queue", queueName, "error", err)
			c.JSON(http.StatusInternalServerError, errorResponse{
				Code:    "INTERNAL_ERROR",
				Message: "internal server error",
			})
		}
		return
	}

	// Select the target partition.
	partIdx := selectPartition(req.Key, len(partitions))
	partition := partitions[partIdx]

	// Forward to the primary broker.
	brokerResp, err := h.broker.Append(ctx, partition.PrimaryBrokerAddr, queueName, partIdx,
		client.BrokerAppendRequest{
			Payload:    req.Payload,
			Key:        req.Key,
			Attributes: req.Attributes,
		})
	if err != nil {
		// Invalidate the routing cache — the primary broker may have changed
		// since the cache entry was populated (e.g. a failover occurred).
		h.routing.InvalidateRouting(queueName)
		h.logger.ErrorContext(ctx, "broker append failed",
			"queue", queueName, "partition", partIdx,
			"broker", partition.PrimaryBrokerAddr, "error", err)
		c.JSON(http.StatusBadGateway, errorResponse{
			Code:    "BROKER_ERROR",
			Message: "failed to write message to broker",
		})
		return
	}

	h.logger.InfoContext(ctx, "message produced",
		"queue", queueName, "partition", partIdx,
		"offset", brokerResp.Offset, "message_id", brokerResp.MessageID)

	c.JSON(http.StatusCreated, produceResponse{
		QueueName: queueName,
		Partition: partIdx,
		Offset:    brokerResp.Offset,
		MessageID: brokerResp.MessageID,
	})
}

// selectPartition picks a partition index for a message.
//
// When key is non-empty, FNV-32a is used to hash the key to a partition.
// This guarantees that all messages with the same key land on the same
// partition — preserving ordering for related messages (FR-012, NFR-011).
//
// When key is empty, a random partition is chosen to distribute load evenly.
func selectPartition(key string, numPartitions int) int {
	if key == "" {
		return rand.IntN(numPartitions)
	}
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32()) % numPartitions
}
