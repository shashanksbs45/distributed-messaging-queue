package logging

import (
	"log/slog"
	"os"
)

// New returns a structured JSON logger at the given level.
// level must be one of: "debug", "info", "warn", "error".
// Unrecognised values default to "info".
func New(level string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: parseLevel(level),
	}))
}

// NewLogger returns a structured JSON logger with a "service" attribute
// pre-populated. The log level is read from the LOG_LEVEL environment variable
// (default: "info"), so the caller does not need to pass a config struct.
func NewLogger(service string) *slog.Logger {
	level := os.Getenv("LOG_LEVEL")
	if level == "" {
		level = "info"
	}
	return New(level).With("service", service)
}

func parseLevel(level string) slog.Level {
	switch level {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
