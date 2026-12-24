// Command notifyd is the service: the REST and SSE surface for recipients, the gRPC surface for producers,
// and the dispatcher and the maintenance jobs, in one process or split by role (D31). Everything it needs
// is in its environment (docs/configuration.md), and what it is built from is the packages of this module:
// this file and its neighbours only assemble them, and hold no rule of their own.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	_ "time/tzdata" // zone names are validated against the database, and a minimal image has none
)

func main() {
	log := newLogger(os.Stdout, os.Getenv)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// Once the first signal has begun the stop, the next one ends the process at once.
	context.AfterFunc(ctx, stop)
	code := run(ctx, os.Args[1:], os.Getenv, log)
	stop()
	os.Exit(code)
}

// serve runs the service until ctx ends.
func serve(ctx context.Context, getenv func(string) string, log *slog.Logger) int {
	log.Info("notifyd is starting", "version", version(), "go", runtime.Version())
	cfg, err := LoadConfig(getenv)
	if err != nil {
		log.Error("the configuration is not usable", "error", err.Error())
		return 2
	}
	svc, err := Build(ctx, cfg, log)
	if err != nil {
		log.Error("the service could not start", "error", err.Error())
		return 1
	}
	defer svc.Close()
	log.Info("notifyd is serving", "role", cfg.Role, "http", svc.HTTPAddr(), "grpc", svc.GRPCAddr(), "realms", len(cfg.Bindings.Realms()))
	if err := svc.Run(ctx); err != nil {
		log.Error("the service stopped", "error", err.Error())
		return 1
	}
	log.Info("notifyd stopped")
	return 0
}
