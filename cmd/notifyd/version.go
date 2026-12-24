package main

import (
	"io"
	"log/slog"
	"runtime/debug"
)

// buildVersion is stubbed.
func buildVersion(string, *debug.BuildInfo) string { return "" }

// newLogger is stubbed.
func newLogger(w io.Writer, _ func(string) string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, nil))
}

// version is stubbed.
func version() string { return "stub" }
