package main

import (
	"io"
	"log/slog"
	"runtime/debug"
	"strings"
)

// linkedVersion is the release the binary was built as, when the build says:
// -ldflags "-X main.linkedVersion=v1.2.3".
var linkedVersion string

// version names this build.
func version() string {
	info, _ := debug.ReadBuildInfo()
	return buildVersion(linkedVersion, info)
}

// buildVersion is what the link gave, else the module's version, which the Go command takes from the
// checkout's tag or commit, else "(devel)".
func buildVersion(linked string, info *debug.BuildInfo) string {
	switch {
	case linked != "":
		return linked
	case info != nil && info.Main.Version != "":
		return info.Main.Version
	}
	return "(devel)"
}

// logLevel reads NOTIFY_LOG_LEVEL: debug, info (the default), warn or error, in any case.
func logLevel(getenv func(string) string) (slog.Level, error) {
	v := strings.TrimSpace(getenv("NOTIFY_LOG_LEVEL"))
	if v == "" {
		return slog.LevelInfo, nil
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(v)); err != nil {
		return slog.LevelInfo, err
	}
	return level, nil
}

// newLogger logs JSON to w from NOTIFY_LOG_LEVEL up. A value that is not a level logs from info, so that
// LoadConfig's refusal of it is written.
func newLogger(w io.Writer, getenv func(string) string) *slog.Logger {
	level, _ := logLevel(getenv)
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
}
