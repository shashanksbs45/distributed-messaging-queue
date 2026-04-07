package handler

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// BrokerRegistrar is the persistence interface required by HeartbeatHandler.
type BrokerRegistrar interface {
	UpsertBroker(ctx context.Context, b models.BrokerNode) error
}

// HeartbeatHandler handles POST /internal/v1/heartbeat.
// Brokers call this endpoint on every heartbeat interval to register
// themselves and keep their status as "healthy" in the metadata store.
type HeartbeatHandler struct {
	store  BrokerRegistrar
	logger *slog.Logger
}

// NewHeartbeatHandler creates a HeartbeatHandler.
func NewHeartbeatHandler(store BrokerRegistrar, logger *slog.Logger) *HeartbeatHandler {
	return &HeartbeatHandler{store: store, logger: logger}
}

// RegisterRoutes attaches the handler to the provided router group.
// Expected base group: /internal/v1
func (h *HeartbeatHandler) RegisterRoutes(rg *gin.RouterGroup) {
	rg.POST("/heartbeat", h.Heartbeat)
}

// heartbeatRequest is the JSON body sent by a broker on each heartbeat.
type heartbeatRequest struct {
	BrokerID string `json:"broker_id" binding:"required"`
	Address  string `json:"address"   binding:"required"`
}

// Heartbeat handles POST /internal/v1/heartbeat.
// On success it responds 200 OK; the broker ignores the body.
func (h *HeartbeatHandler) Heartbeat(c *gin.Context) {
	var req heartbeatRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{
			Code:    "INVALID_REQUEST",
			Message: err.Error(),
		})
		return
	}

	err := h.store.UpsertBroker(c.Request.Context(), models.BrokerNode{
		ID:      req.BrokerID,
		Address: req.Address,
		Status:  "healthy",
	})
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "heartbeat upsert failed",
			"broker_id", req.BrokerID, "error", err)
		c.JSON(http.StatusInternalServerError, errorResponse{
			Code:    "INTERNAL_ERROR",
			Message: "internal server error",
		})
		return
	}

	h.logger.DebugContext(c.Request.Context(), "heartbeat received",
		"broker_id", req.BrokerID, "address", req.Address)

	c.Status(http.StatusOK)
}
