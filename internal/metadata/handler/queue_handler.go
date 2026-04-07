package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/metadata/assignment"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// QueueStorer is the persistence interface required by QueueHandler.
// Defined here, alongside the code that uses it, per project conventions.
type QueueStorer interface {
	CreateQueue(ctx context.Context, q models.Queue) (models.Queue, error)
	GetQueue(ctx context.Context, name string) (models.Queue, error)
	ListQueues(ctx context.Context) ([]models.Queue, error)
	DeleteQueue(ctx context.Context, name string) error
}

// BrokerLister returns the currently healthy broker nodes.
// Used to select brokers when assigning partitions on queue creation.
type BrokerLister interface {
	ListHealthyBrokers(ctx context.Context) ([]models.BrokerNode, error)
}

// PartitionCreator persists the partition assignments produced by the assigner.
type PartitionCreator interface {
	CreatePartitions(ctx context.Context, assignments []models.PartitionAssignment) error
}

// QueueHandler handles HTTP requests for queue lifecycle operations on the
// Metadata Service internal API (/internal/v1/queues).
type QueueHandler struct {
	store      QueueStorer
	brokers    BrokerLister
	partitions PartitionCreator
	logger     *slog.Logger
}

// NewQueueHandler creates a QueueHandler.
// brokers and partitions are used to assign broker nodes when a queue is created.
func NewQueueHandler(store QueueStorer, brokers BrokerLister, partitions PartitionCreator, logger *slog.Logger) *QueueHandler {
	return &QueueHandler{store: store, brokers: brokers, partitions: partitions, logger: logger}
}

// RegisterRoutes attaches the handler methods to the provided Gin router group.
// Expected base group: /internal/v1
func (h *QueueHandler) RegisterRoutes(rg *gin.RouterGroup) {
	queues := rg.Group("/queues")
	queues.POST("", h.Create)
	queues.GET("", h.List)
	queues.DELETE("/:name", h.Delete)
}

// createRequest is the JSON body for POST /internal/v1/queues.
type createRequest struct {
	Name                string `json:"name"                 binding:"required"`
	PartitionCount      int    `json:"partition_count"      binding:"required,min=1"`
	ReplicationFactor   int    `json:"replication_factor"   binding:"required,min=1"`
	RetentionTTLSeconds int    `json:"retention_ttl_seconds"`
	DLQName             string `json:"dlq_name"`
}

// errorResponse is the standard error envelope returned on all non-2xx responses.
type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Create handles POST /internal/v1/queues.
// Called by the Frontend Service when a client creates a new queue.
//
// After persisting the queue, it:
//  1. Lists healthy brokers.
//  2. Computes round-robin partition assignments via the assignment package.
//  3. Persists the assignments.
//
// Responds 201 on success, 409 on duplicate name, 503 when no brokers are
// available to satisfy the queue's replication factor.
func (h *QueueHandler) Create(c *gin.Context) {
	var req createRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_REQUEST",
			Message: err.Error(),
		})
		return
	}

	if req.RetentionTTLSeconds == 0 {
		req.RetentionTTLSeconds = 86400 // default: 24 h
	}

	ctx := c.Request.Context()

	created, err := h.store.CreateQueue(ctx, models.Queue{
		Name:                req.Name,
		PartitionCount:      req.PartitionCount,
		ReplicationFactor:   req.ReplicationFactor,
		RetentionTTLSeconds: req.RetentionTTLSeconds,
		DLQName:             req.DLQName,
	})
	if err != nil {
		if errors.Is(err, models.ErrQueueAlreadyExists) {
			c.JSON(http.StatusConflict, errorResponse{
				Code:    "QUEUE_ALREADY_EXISTS",
				Message: "a queue with this name already exists",
			})
			return
		}
		h.logger.ErrorContext(ctx, "create queue failed", "queue", req.Name, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	// Assign broker nodes to each partition using round-robin placement.
	brokers, err := h.brokers.ListHealthyBrokers(ctx)
	if err != nil {
		h.logger.ErrorContext(ctx, "list brokers failed during queue creation",
			"queue", req.Name, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	assignments, err := assignment.Assign(created.ID, req.PartitionCount, req.ReplicationFactor, brokers)
	if err != nil {
		// Not enough brokers to satisfy the replication factor.
		h.logger.WarnContext(ctx, "broker assignment failed",
			"queue", req.Name, "error", err)
		c.JSON(http.StatusServiceUnavailable, errorResponse{
			Code:    "NO_HEALTHY_BROKER",
			Message: err.Error(),
		})
		return
	}

	if err := h.partitions.CreatePartitions(ctx, assignments); err != nil {
		h.logger.ErrorContext(ctx, "create partitions failed",
			"queue", req.Name, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	h.logger.InfoContext(ctx, "queue created",
		"queue", created.Name, "partitions", req.PartitionCount)
	c.JSON(http.StatusCreated, created)
}

// List handles GET /internal/v1/queues.
// Returns all queues ordered by creation time.
func (h *QueueHandler) List(c *gin.Context) {
	queues, err := h.store.ListQueues(c.Request.Context())
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "list queues failed", "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{"queues": queues})
}

// Delete handles DELETE /internal/v1/queues/:name.
// Removes the queue and all its dependent rows (partition assignments,
// consumer group offsets) via ON DELETE CASCADE in the database.
// Responds 204 on success, 404 if the queue does not exist.
func (h *QueueHandler) Delete(c *gin.Context) {
	name := c.Param("name")

	err := h.store.DeleteQueue(c.Request.Context(), name)
	if err != nil {
		if errors.Is(err, models.ErrQueueNotFound) {
			c.JSON(http.StatusNotFound, errorResponse{
				Code:    "QUEUE_NOT_FOUND",
				Message: "queue not found",
			})
			return
		}
		h.logger.ErrorContext(c.Request.Context(), "delete queue failed",
			"queue", name, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	h.logger.InfoContext(c.Request.Context(), "queue deleted", "queue", name)
	c.Status(http.StatusNoContent)
}
