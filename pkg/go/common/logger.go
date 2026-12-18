package common

import (
	"log/slog"
	"os"
)

// NewLogger returns a structured JSON logger with the service name attached.
func NewLogger(service string) *slog.Logger {
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	return slog.New(handler).With("service", service)
}
