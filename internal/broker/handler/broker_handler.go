package handler

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/broker/log"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/config"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// BrokerHandler serves the internal HTTP API consumed by the Frontend Service
// and by other broker nodes during replication.
//
// Routes (registered via RegisterRoutes):
//
//	POST   /internal/v1/partitions/:queue/:partition/messages   → AppendMessage
//	GET    /internal/v1/partitions/:queue/:partition/messages   → ReadMessages
//	POST   /internal/v1/partitions/:queue/:partition/replicate  → ReplicateMessage
//	GET    /health                                              → HealthCheck
type BrokerHandler struct {
	logs   map[string]log.PartitionLog // key: "queueName/partitionIdx"
	mu     sync.RWMutex
	cfg    config.BrokerConfig
	logger *slog.Logger
}

// NewBrokerHandler creates a BrokerHandler backed by cfg and logger.
// Partition logs are opened on first access and cached for the lifetime of
// the process.
func NewBrokerHandler(cfg config.BrokerConfig, logger *slog.Logger) *BrokerHandler {
	return &BrokerHandler{
		logs:   make(map[string]log.PartitionLog),
		cfg:    cfg,
		logger: logger,
	}
}

// RegisterRoutes attaches handler methods to the provided Gin engine.
func (h *BrokerHandler) RegisterRoutes(r *gin.Engine) {
	internal := r.Group("/internal/v1/partitions/:queue/:partition")
	internal.POST("/messages", h.AppendMessage)
	internal.GET("/messages", h.ReadMessages)
	internal.POST("/replicate", h.ReplicateMessage)

	r.GET("/health", h.HealthCheck)
}

// ---- request / response types -----------------------------------------------

// errorResponse is the standard error envelope for non-2xx responses.
type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// appendRequest is the JSON body for POST .../messages.
type appendRequest struct {
	// Payload is the raw message body, base64-encoded (per FR-011).
	Payload    string            `json:"payload"    binding:"required"`
	Key        string            `json:"key"`
	Attributes map[string]string `json:"attributes"`
}

// appendResponse is returned on a successful append (HTTP 201).
type appendResponse struct {
	Offset    int64  `json:"offset"`
	MessageID string `json:"message_id"`
}

// readResponse is returned for a successful batch read (HTTP 200).
type readResponse struct {
	Messages   []models.Message `json:"messages"`
	NextOffset int64            `json:"next_offset"`
}

// replicateRequest is the JSON body for POST .../replicate.
// The offset field is supplied by the primary broker; replicas must store the
// record at that exact logical position. For now Append is used directly —
// exact-offset enforcement is added in Epic 3.
type replicateRequest struct {
	Offset     int64             `json:"offset"   binding:"required"`
	Payload    string            `json:"payload"  binding:"required"`
	Key        string            `json:"key"`
	Attributes map[string]string `json:"attributes"`
}

// ---- handler methods ---------------------------------------------------------

// AppendMessage handles POST /internal/v1/partitions/:queue/:partition/messages.
// Called by the Frontend Service when a producer publishes a message.
func (h *BrokerHandler) AppendMessage(c *gin.Context) {
	queue, partitionIdx, ok := h.parseParams(c)
	if !ok {
		return
	}

	var req appendRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_REQUEST",
			Message: err.Error(),
		})
		return
	}

	payload, err := base64.StdEncoding.DecodeString(req.Payload)
	if err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_PAYLOAD",
			Message: "payload must be valid base64",
		})
		return
	}

	pl, err := h.getOrCreateLog(queue, partitionIdx)
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "open partition log failed",
			"queue", queue, "partition", partitionIdx, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "failed to open partition log",
		})
		return
	}

	msg := &models.Message{
		MessageID:   newMessageID(),
		QueueName:   queue,
		Partition:   partitionIdx,
		Key:         req.Key,
		Payload:     payload,
		Attributes:  req.Attributes,
		PublishedAt: time.Now().UTC(),
	}

	offset, err := pl.Append(c.Request.Context(), msg)
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "append message failed",
			"queue", queue, "partition", partitionIdx, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "failed to append message",
		})
		return
	}

	h.logger.InfoContext(c.Request.Context(), "message appended",
		"queue", queue, "partition", partitionIdx, "offset", offset)

	c.JSON(http.StatusCreated, appendResponse{
		Offset:    offset,
		MessageID: msg.MessageID,
	})
}

// ReadMessages handles GET /internal/v1/partitions/:queue/:partition/messages.
// Called by the Frontend Service to fetch a batch of messages for a consumer.
//
// Query params:
//
//	from_offset  int   required – first offset to return
//	max          int   optional – max messages to return (default 10)
func (h *BrokerHandler) ReadMessages(c *gin.Context) {
	queue, partitionIdx, ok := h.parseParams(c)
	if !ok {
		return
	}

	fromOffsetStr := c.Query("from_offset")
	if fromOffsetStr == "" {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "MISSING_PARAM",
			Message: "from_offset query parameter is required",
		})
		return
	}
	fromOffset, err := strconv.ParseInt(fromOffsetStr, 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_PARAM",
			Message: "from_offset must be an integer",
		})
		return
	}

	maxCount := 10
	if maxStr := c.Query("max"); maxStr != "" {
		if n, err := strconv.Atoi(maxStr); err == nil && n > 0 {
			maxCount = n
		}
	}

	pl, err := h.getOrCreateLog(queue, partitionIdx)
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "open partition log failed",
			"queue", queue, "partition", partitionIdx, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "failed to open partition log",
		})
		return
	}

	msgs, err := pl.Read(c.Request.Context(), fromOffset, maxCount)
	if err != nil {
		if errors.Is(err, log.ErrOffsetOutOfRange) {
			// No messages yet at this offset — return an empty batch rather than an error.
			c.JSON(http.StatusOK, readResponse{Messages: []models.Message{}, NextOffset: fromOffset})
			return
		}
		h.logger.ErrorContext(c.Request.Context(), "read messages failed",
			"queue", queue, "partition", partitionIdx, "from_offset", fromOffset, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "failed to read messages",
		})
		return
	}

	nextOffset := fromOffset
	if len(msgs) > 0 {
		nextOffset = msgs[len(msgs)-1].Offset + 1
	}

	c.JSON(http.StatusOK, readResponse{Messages: msgs, NextOffset: nextOffset})
}

// ReplicateMessage handles POST /internal/v1/partitions/:queue/:partition/replicate.
// Called by the primary broker to push a record to a replica at a specific offset.
// Epic 3 will enforce exact-offset ordering; for now the record is simply appended.
func (h *BrokerHandler) ReplicateMessage(c *gin.Context) {
	queue, partitionIdx, ok := h.parseParams(c)
	if !ok {
		return
	}

	var req replicateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_REQUEST",
			Message: err.Error(),
		})
		return
	}

	payload, err := base64.StdEncoding.DecodeString(req.Payload)
	if err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_PAYLOAD",
			Message: "payload must be valid base64",
		})
		return
	}

	pl, err := h.getOrCreateLog(queue, partitionIdx)
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "open partition log failed (replicate)",
			"queue", queue, "partition", partitionIdx, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "failed to open partition log",
		})
		return
	}

	msg := &models.Message{
		MessageID:   newMessageID(),
		QueueName:   queue,
		Partition:   partitionIdx,
		Key:         req.Key,
		Payload:     payload,
		Attributes:  req.Attributes,
		PublishedAt: time.Now().UTC(),
	}

	offset, err := pl.Append(c.Request.Context(), msg)
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "replicate append failed",
			"queue", queue, "partition", partitionIdx, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "failed to replicate message",
		})
		return
	}

	h.logger.InfoContext(c.Request.Context(), "message replicated",
		"queue", queue, "partition", partitionIdx, "offset", offset)

	c.JSON(http.StatusOK, gin.H{"offset": offset})
}

// HealthCheck handles GET /health.
// Returns 200 with this broker's ID to confirm the process is alive.
func (h *BrokerHandler) HealthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":    "ok",
		"broker_id": h.cfg.BrokerID,
	})
}

// ---- helpers -----------------------------------------------------------------

// parseParams extracts and validates the :queue and :partition path params.
// It writes the error response and returns false on failure.
func (h *BrokerHandler) parseParams(c *gin.Context) (queue string, partitionIdx int, ok bool) {
	queue = c.Param("queue")
	if queue == "" {
		c.JSON(http.StatusBadRequest, errorResponse{Code: "INVALID_PARAM", Message: "queue is required"})
		return "", 0, false
	}

	partStr := c.Param("partition")
	idx, err := strconv.Atoi(partStr)
	if err != nil || idx < 0 {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_PARAM",
			Message: "partition must be a non-negative integer",
		})
		return "", 0, false
	}

	return queue, idx, true
}

// getOrCreateLog returns the PartitionLog for (queue, partitionIdx), opening
// and caching it if it does not yet exist. Safe for concurrent callers.
func (h *BrokerHandler) getOrCreateLog(queue string, partitionIdx int) (log.PartitionLog, error) {
	key := fmt.Sprintf("%s/%d", queue, partitionIdx)

	// Fast path: log already cached.
	h.mu.RLock()
	pl, exists := h.logs[key]
	h.mu.RUnlock()
	if exists {
		return pl, nil
	}

	// Slow path: open and cache under write lock.
	h.mu.Lock()
	defer h.mu.Unlock()
	// Double-check: another goroutine may have raced ahead.
	if pl, exists = h.logs[key]; exists {
		return pl, nil
	}

	pl, err := log.OpenPartitionLog(h.cfg.DataDir, queue, partitionIdx, log.BrokerLogConfig{
		SegmentMaxBytes:    h.cfg.LogSegmentMaxBytes,
		SyncMode:           h.cfg.LogSyncMode,
		IndexIntervalBytes: h.cfg.LogIndexIntervalBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("open partition log %s: %w", key, err)
	}

	h.logs[key] = pl
	return pl, nil
}

// newMessageID returns a random UUID v4 string using crypto/rand.
// No external dependency required — the format matches RFC 4122 §4.4.
func newMessageID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	// Set version 4 (bits 12-15 of octet 6) and variant bits (bits 6-7 of octet 8).
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	)
}
