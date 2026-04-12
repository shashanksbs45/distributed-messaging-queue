package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	brokerhandler "github.com/shashanksbs45/distributed-messaging-queue/internal/broker/handler"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/broker/heartbeat"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/config"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/logging"
)

func main() {
	cfg := config.LoadBroker()
	logger := logging.NewLogger("broker").With("broker_id", cfg.BrokerID)

	// Use a context tied to OS signals so heartbeat and any other background
	// work stops cleanly before the HTTP server finishes draining.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	// Build router: no default middleware — we choose exactly what runs.
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(requestLogger(logger))

	h := brokerhandler.NewBrokerHandler(cfg, logger)
	h.RegisterRoutes(r)

	srv := &http.Server{
		Addr:    cfg.Addr,
		Handler: r,
	}

	// Send periodic heartbeats to the Metadata Service.
	go heartbeat.Start(ctx, cfg, logger)

	// Start HTTP server in background; main goroutine waits for a signal.
	go func() {
		logger.Info("broker listening", "addr", cfg.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	// Block until SIGTERM or SIGINT.
	<-ctx.Done()
	stop() // release signal resources
	logger.Info("shutdown signal received, draining connections")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
		os.Exit(1)
	}

	logger.Info("broker stopped")
}

// requestLogger returns a Gin middleware that emits a structured INFO log line
// for every request: method, path, status code, and latency in milliseconds.
func requestLogger(logger interface{ InfoContext(context.Context, string, ...any) }) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		logger.InfoContext(c.Request.Context(), "request",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"latency_ms", time.Since(start).Milliseconds(),
		)
	}
}
