package main

import (
	"context"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/truongpx396/intel-notification/migrations"
)

// run is what notifyd was asked to do: serve, with no argument, or `migrate`, which applies the schema and
// exits. It returns the exit status: 2 for what cannot be done as asked, 1 for what failed.
func run(ctx context.Context, args []string, getenv func(string) string, log *slog.Logger) int {
	switch {
	case len(args) == 0:
		return serve(ctx, getenv, log)
	case len(args) == 1 && args[0] == "migrate":
		return migrate(ctx, getenv, log)
	}
	log.Error("unknown command: notifyd takes no argument, or migrate", "args", args)
	return 2
}

// migrate applies the schema to the database NOTIFY_PG_OWNER_DSN names, or NOTIFY_PG_DSN without it, as the
// role it connects with, which then owns it (D65). It needs nothing else of the configuration, so it can run
// before the service can start.
func migrate(ctx context.Context, getenv func(string) string, log *slog.Logger) int {
	setting := "NOTIFY_PG_OWNER_DSN"
	dsn := strings.TrimSpace(getenv(setting))
	if dsn == "" {
		setting = "NOTIFY_PG_DSN"
		dsn = strings.TrimSpace(getenv(setting))
	}
	if dsn == "" {
		log.Error("NOTIFY_PG_OWNER_DSN or NOTIFY_PG_DSN is required to migrate")
		return 2
	}
	// Read as a pool's, so the pool's own parameters in it are not sent to the server.
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		log.Error(setting+" is not a connection string", "error", err.Error())
		return 2
	}
	conn, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		log.Error("no answer from PostgreSQL", "error", err.Error())
		return 1
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	applied, err := migrations.Apply(ctx, conn)
	if err != nil {
		log.Error("the schema was not brought up to date", "applied", applied, "error", err.Error())
		return 1
	}
	log.Info("the schema is up to date", "applied", applied)
	return 0
}
