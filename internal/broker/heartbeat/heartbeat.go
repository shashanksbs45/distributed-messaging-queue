package heartbeat

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/config"
)

// Start sends a heartbeat to the Metadata Service on every
// cfg.HeartbeatIntervalSeconds until ctx is cancelled.
//
// The heartbeat body is:
//
//	{ "broker_id": "<id>", "address": "<addr>" }
//
// A failed heartbeat is logged as a warning but never crashes the caller.
func Start(ctx context.Context, cfg config.BrokerConfig, logger *slog.Logger) {
	interval := time.Duration(cfg.HeartbeatIntervalSeconds) * time.Second
	if interval <= 0 {
		interval = 5 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	url := cfg.MetadataServiceAddr + "/internal/v1/heartbeat"

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := send(ctx, url, cfg.BrokerID, cfg.Addr); err != nil {
				logger.WarnContext(ctx, "heartbeat failed",
					"broker_id", cfg.BrokerID, "error", err)
			} else {
				logger.DebugContext(ctx, "heartbeat sent", "broker_id", cfg.BrokerID)
			}
		}
	}
}

// send POSTs a single heartbeat to url. It uses ctx for cancellation so the
// outbound HTTP call is also cancelled cleanly on shutdown.
var heartbeatHTTPClient = &http.Client{Timeout: 3 * time.Second}

func send(ctx context.Context, url, brokerID, addr string) error {
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	body, err := json.Marshal(map[string]string{
		"broker_id": brokerID,
		"address":   addr,
	})
	if err != nil {
		return fmt.Errorf("marshal heartbeat body: %w", err)
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build heartbeat request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := heartbeatHTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("send heartbeat: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("heartbeat rejected (HTTP %d)", resp.StatusCode)
	}
	return nil
}
