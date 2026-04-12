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
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/config"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/logging"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/metadata/handler"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/metadata/healthcheck"
	"github.com/shashanksbs45/distributed-messaging-queue/internal/metadata/storage/postgres"
)

func main() {
	cfg := config.LoadMetadata()
	logger := logging.New(cfg.LogLevel).With("service", "metadata")

	// Honour SIGINT / SIGTERM for graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Connect to PostgreSQL.
	pool, err := pgxpool.New(ctx, cfg.DBDSN)
	if err != nil {
		logger.Error("connect to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("ping database", "error", err)
		os.Exit(1)
	}
	logger.Info("database connected")

	// Instantiate stores.
	queueStore := postgres.NewQueueStore(pool)
	brokerStore := postgres.NewBrokerStore(pool)
	partitionStore := postgres.NewPartitionStore(pool)
	offsetStore := postgres.NewOffsetStore(pool)

	// Instantiate handlers.
	queueHandler := handler.NewQueueHandler(queueStore, brokerStore, logger)
	heartbeatHandler := handler.NewHeartbeatHandler(brokerStore, logger)
	routingHandler := handler.NewRoutingHandler(partitionStore, logger)
	offsetHandler := handler.NewOffsetHandler(offsetStore, logger)

	// Start background healthcheck — marks stale brokers unhealthy and
	// promotes replicas to primary when a primary broker fails.
	checker := healthcheck.New(cfg, brokerStore, partitionStore, logger)
	go checker.Start(ctx)

	// Build Gin router.
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	internal := r.Group("/internal/v1")
	queueHandler.RegisterRoutes(internal)
	heartbeatHandler.RegisterRoutes(internal)
	routingHandler.RegisterRoutes(internal)
	offsetHandler.RegisterRoutes(internal)

	// Health endpoint: checks DB connectivity so liveness probes work correctly.
	r.GET("/health", func(c *gin.Context) {
		if err := pool.Ping(c.Request.Context()); err != nil {
			logger.Warn("database healthcheck failed", "error", err)
			c.JSON(http.StatusServiceUnavailable, gin.H{
				"status": "unhealthy",
			})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	srv := &http.Server{
		Addr:         cfg.Addr,
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Shut down the HTTP server gracefully when the context is cancelled.
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful shutdown error", "error", err)
		}
	}()

	logger.Info("metadata service listening", "addr", cfg.Addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server error", "error", err)
		os.Exit(1)
	}
	logger.Info("metadata service stopped")
}
