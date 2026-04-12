package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/metadata/storage/postgres"
)

// OffsetQuerier is the persistence interface required by OffsetHandler.
type OffsetQuerier interface {
	GetOffset(ctx context.Context, queueName, group string, partitionIdx int) (int64, error)
	CommitOffset(ctx context.Context, queueName, group string, partitionIdx int, offset int64) error
}

// OffsetHandler handles the consumer group offset endpoints:
//
//	GET  /internal/v1/offsets/:queue/:group?partition=N   → fetch committed offset
//	POST /internal/v1/offsets/:queue/:group               → commit a new offset
type OffsetHandler struct {
	store  OffsetQuerier
	logger *slog.Logger
}

// NewOffsetHandler creates an OffsetHandler.
func NewOffsetHandler(store OffsetQuerier, logger *slog.Logger) *OffsetHandler {
	return &OffsetHandler{store: store, logger: logger}
}

// RegisterRoutes attaches the handler to the provided router group.
// Expected base group: /internal/v1
func (h *OffsetHandler) RegisterRoutes(rg *gin.RouterGroup) {
	offsets := rg.Group("/offsets/:queue/:group")
	offsets.GET("", h.GetOffset)
	offsets.POST("", h.CommitOffset)
}

// getOffsetResponse is returned by the GET endpoint.
type getOffsetResponse struct {
	QueueName     string `json:"queue_name"`
	ConsumerGroup string `json:"consumer_group"`
	PartitionIdx  int    `json:"partition_index"`
	// CommittedOffset is 0 when the consumer has never committed (no row yet).
	CommittedOffset int64 `json:"committed_offset"`
}

// commitOffsetRequest is the JSON body for the POST endpoint.
type commitOffsetRequest struct {
	PartitionIndex int   `json:"partition_index" binding:"min=0"`
	Offset         int64 `json:"offset"          binding:"min=0"`
}

// GetOffset handles GET /internal/v1/offsets/:queue/:group?partition=N.
//
// The partition query parameter defaults to 0 when omitted.
// Returns 0 as the committed offset if the consumer group has never committed
// (i.e. it should start reading from the beginning of the log).
func (h *OffsetHandler) GetOffset(c *gin.Context) {
	queueName := c.Param("queue")
	group := c.Param("group")

	partitionIdx, ok := parsePartitionParam(c)
	if !ok {
		return
	}

	offset, err := h.store.GetOffset(c.Request.Context(), queueName, group, partitionIdx)
	if err != nil {
		if errors.Is(err, postgres.ErrOffsetNotFound) {
			// No committed offset yet — return 0 so the consumer starts from
			// the beginning.  This is not an error condition.
			c.JSON(http.StatusOK, getOffsetResponse{
				QueueName:       queueName,
				ConsumerGroup:   group,
				PartitionIdx:    partitionIdx,
				CommittedOffset: 0,
			})
			return
		}
		h.logger.ErrorContext(c.Request.Context(), "get offset failed",
			"queue", queueName, "group", group, "partition", partitionIdx, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	c.JSON(http.StatusOK, getOffsetResponse{
		QueueName:       queueName,
		ConsumerGroup:   group,
		PartitionIdx:    partitionIdx,
		CommittedOffset: offset,
	})
}

// CommitOffset handles POST /internal/v1/offsets/:queue/:group.
// Responds 204 No Content on success.
func (h *OffsetHandler) CommitOffset(c *gin.Context) {
	queueName := c.Param("queue")
	group := c.Param("group")

	var req commitOffsetRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_REQUEST",
			Message: err.Error(),
		})
		return
	}

	err := h.store.CommitOffset(c.Request.Context(), queueName, group, req.PartitionIndex, req.Offset)
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "commit offset failed",
			"queue", queueName, "group", group,
			"partition", req.PartitionIndex, "offset", req.Offset, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	h.logger.InfoContext(c.Request.Context(), "offset committed",
		"queue", queueName, "consumer_group", group,
		"partition", req.PartitionIndex, "offset", req.Offset)

	c.Status(http.StatusNoContent)
}

// parsePartitionParam reads the ?partition=N query parameter.
// Defaults to 0 when the parameter is absent.  Writes a 400 response and
// returns false when the value is present but not a valid non-negative integer.
func parsePartitionParam(c *gin.Context) (int, bool) {
	raw := c.Query("partition")
	if raw == "" {
		return 0, true
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_PARAM",
			Message: "partition must be a non-negative integer",
		})
		return 0, false
	}
	return n, true
}
