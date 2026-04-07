package handler

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// RoutingQuerier is the persistence interface required by RoutingHandler.
type RoutingQuerier interface {
	GetRoutingForQueue(ctx context.Context, queueName string) ([]models.PartitionRouting, error)
}

// RoutingHandler handles GET /internal/v1/queues/:name/routing.
// The Frontend Service calls this to resolve broker addresses before
// forwarding a produce or consume request.
type RoutingHandler struct {
	store  RoutingQuerier
	logger *slog.Logger
}

// NewRoutingHandler creates a RoutingHandler.
func NewRoutingHandler(store RoutingQuerier, logger *slog.Logger) *RoutingHandler {
	return &RoutingHandler{store: store, logger: logger}
}

// RegisterRoutes attaches the handler to the provided router group.
// Expected base group: /internal/v1
func (h *RoutingHandler) RegisterRoutes(rg *gin.RouterGroup) {
	rg.GET("/queues/:name/routing", h.GetRouting)
}

// routingResponse is the JSON body returned on a successful routing lookup.
type routingResponse struct {
	Partitions []models.PartitionRouting `json:"partitions"`
}

// GetRouting handles GET /internal/v1/queues/:name/routing.
//
// Returns 404 when the queue does not exist (no partition rows found).
// Returns 503 when a partition's primary broker address is empty, which
// indicates that all primary brokers for that partition have failed and the
// healthcheck has not yet promoted a replica.
func (h *RoutingHandler) GetRouting(c *gin.Context) {
	name := c.Param("name")

	partitions, err := h.store.GetRoutingForQueue(c.Request.Context(), name)
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "routing lookup failed",
			"queue", name, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	// No partition rows → queue does not exist.
	if len(partitions) == 0 {
		c.JSON(http.StatusNotFound, errorResponse{
			Code:    "QUEUE_NOT_FOUND",
			Message: "queue not found or has no partition assignments",
		})
		return
	}

	// If any partition has an empty primary address the broker is down and no
	// replica has been promoted yet.  Return 503 so the producer/consumer can
	// retry or surface the error to the client.
	for _, p := range partitions {
		if p.PrimaryBrokerAddr == "" {
			c.JSON(http.StatusServiceUnavailable, errorResponse{
				Code:    "NO_HEALTHY_BROKER",
				Message: "no healthy broker available for one or more partitions",
			})
			return
		}
	}

	c.JSON(http.StatusOK, routingResponse{Partitions: partitions})
}
