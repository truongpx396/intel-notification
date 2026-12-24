//go:build integration

// Package pgtest runs integration tests against a real PostgreSQL started by
// Testcontainers.
//
// One container serves a whole test binary. Each TEST gets its own database,
// cloned from a template that already holds the migrations, the non-superuser
// owner role and any prepared state, so every test can call t.Parallel() and no
// test can see another's rows. Cloning a template takes tens of milliseconds;
// re-running migrations per test would take seconds.
//
// Tests run as the table owner — neither superuser nor BYPASSRLS — because that
// is the role the engine runs as, and the only one that proves forced row-level
// security holds. A superuser pool on the same database is available for
// fixtures that must bypass it.
package pgtest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/truongpx396/intel-notification/migrations"
)

const (
	ownerRole     = "notify_owner"
	ownerPassword = "owner"
	// appRole is the role a deployment serves as (D65): it reads and writes what the owner creates, by the
	// owner's default privileges, and owns nothing.
	appRole     = "notify_app"
	appPassword = "app"
	templateDB  = "notify_template"
)

// Prepare runs against the template, as the owner, before it is frozen — for
// state every test needs, such as partitions covering the current month.
type Prepare func(ctx context.Context, owner *pgxpool.Pool) error

type cluster struct {
	container *tcpostgres.PostgresContainer
	super     *pgxpool.Config // superuser, maintenance database
	admin     *pgxpool.Pool
	mu        sync.Mutex // serializes CREATE DATABASE … TEMPLATE
	seq       atomic.Int64
}

var shared *cluster

// Main starts the container, builds the template, runs the tests and tears
// everything down. Call it from TestMain:
//
//	func TestMain(m *testing.M) { os.Exit(pgtest.Main(m, prepare)) }
func Main(m *testing.M, prepare Prepare) int {
	ctx := context.Background()
	c, err := start(ctx, prepare)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgtest: %v\n", err)
		if c != nil {
			c.stop()
		}
		return 1
	}
	shared = c
	code := m.Run()
	c.stop()
	return code
}

func start(ctx context.Context, prepare Prepare) (*cluster, error) {
	// Parallel tests each hold their own pools.
	args := []string{"postgres", "-c", "max_connections=500"}
	// fsync=off keeps the suite fast, and makes a commit free. That is wrong for
	// a throughput benchmark, where the commit is much of the cost, so `make
	// bench` sets PGTEST_DURABLE=1 to leave fsync on.
	if os.Getenv("PGTEST_DURABLE") == "" {
		args = append(args, "-c", "fsync=off")
	}
	// PGTEST_SETTINGS passes extra server settings, space separated, for a run that
	// tunes the server: PGTEST_SETTINGS="max_wal_size=16GB checkpoint_timeout=15min".
	for _, setting := range strings.Fields(os.Getenv("PGTEST_SETTINGS")) {
		args = append(args, "-c", setting)
	}
	// PGTEST_IMAGE runs the suite against another PostgreSQL, `make test-integration
	// PG_IMAGE=postgres:17-alpine` for one. The default is the version the project supports.
	image := imageFrom(os.Getenv("PGTEST_IMAGE"))
	ctr, err := tcpostgres.Run(ctx, image,
		tcpostgres.WithDatabase("postgres"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		testcontainers.WithCmd(args...),
		tcpostgres.BasicWaitStrategies(),
	)
	c := &cluster{container: ctr}
	if err != nil {
		return c, fmt.Errorf("start %s: %w", image, err)
	}
	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return c, err
	}
	if c.super, err = pgxpool.ParseConfig(dsn); err != nil {
		return c, err
	}
	c.super.MaxConns = 4
	if c.admin, err = pgxpool.NewWithConfig(ctx, c.super); err != nil {
		return c, err
	}
	if err := c.checkServer(ctx, image); err != nil {
		return c, err
	}
	for _, stmt := range []string{
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' NOSUPERUSER NOBYPASSRLS", ownerRole, ownerPassword),
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' NOSUPERUSER NOBYPASSRLS", appRole, appPassword),
		"CREATE DATABASE " + templateDB,
	} {
		if _, err := c.admin.Exec(ctx, stmt); err != nil {
			return c, fmt.Errorf("%s: %w", stmt, err)
		}
	}
	if err := c.buildTemplate(ctx); err != nil {
		return c, fmt.Errorf("build template: %w", err)
	}
	if prepare != nil {
		owner, err := c.pool(ctx, templateDB, ownerRole, ownerPassword)
		if err != nil {
			return c, err
		}
		err = prepare(ctx, owner)
		owner.Close()
		if err != nil {
			return c, fmt.Errorf("prepare template: %w", err)
		}
	}
	return c, nil
}

// checkServer says which PostgreSQL the run is on, once, and refuses one that is not the major
// PGTEST_EXPECT_MAJOR names (checkMajor): a CI leg for another major must not pass on this one.
func (c *cluster) checkServer(ctx context.Context, image string) error {
	var num int
	var version string
	if err := c.admin.QueryRow(ctx,
		`SELECT current_setting('server_version_num')::int, current_setting('server_version')`).Scan(&num, &version); err != nil {
		return fmt.Errorf("read the server's version: %w", err)
	}
	fmt.Fprintf(os.Stderr, "pgtest: PostgreSQL %s (%s)\n", version, image)
	return checkMajor(os.Getenv("PGTEST_EXPECT_MAJOR"), num)
}

// buildTemplate applies the schema as the owner role, with the runner a deployment uses, so every
// database a test is given is one a deployment would have: owned by that role, and recorded.
func (c *cluster) buildTemplate(ctx context.Context) error {
	cfg := c.super.ConnConfig.Copy()
	cfg.Database = templateDB
	super, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = super.Close(ctx) }()
	// PostgreSQL 15+ no longer lets PUBLIC create in the public schema; the owner needs CREATE to
	// build it and to provision partitions.
	if err := grantSchema(ctx, super); err != nil {
		return err
	}
	owned := cfg.Copy()
	owned.User, owned.Password = ownerRole, ownerPassword
	owner, err := pgx.ConnectConfig(ctx, owned)
	if err != nil {
		return err
	}
	defer func() { _ = owner.Close(ctx) }()
	_, err = migrations.Apply(ctx, owner)
	return err
}

// grantSchema is what a deployment grants in a database before it is migrated (deploy/initdb): the owner may
// create in it, and what the owner creates the application role may read and write.
func grantSchema(ctx context.Context, super *pgx.Conn) error {
	for _, stmt := range []string{
		"GRANT USAGE, CREATE ON SCHEMA public TO " + ownerRole,
		"GRANT USAGE ON SCHEMA public TO " + appRole,
		"ALTER DEFAULT PRIVILEGES FOR ROLE " + ownerRole + " IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO " + appRole,
	} {
		if _, err := super.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	return nil
}

// pool is a pool on database as the superuser, or as the role and password given.
func (c *cluster) pool(ctx context.Context, database, role, password string) (*pgxpool.Pool, error) {
	cfg := c.super.Copy()
	cfg.ConnConfig.Database = database
	cfg.MaxConns = 4
	if role != "" {
		cfg.ConnConfig.User, cfg.ConnConfig.Password = role, password
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

// clone creates database name from the template. The template must have no
// connections at that instant; a backend that is still exiting after a pool
// closed shows up as object_in_use, which is retried.
func (c *cluster) clone(ctx context.Context, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	stmt := fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s", pgx.Identifier{name}.Sanitize(), templateDB)
	for attempt := 0; ; attempt++ {
		_, err := c.admin.Exec(ctx, stmt)
		var pgErr *pgconn.PgError
		if err == nil || attempt == 50 || !errors.As(err, &pgErr) || pgErr.Code != "55006" {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *cluster) stop() {
	if c.admin != nil {
		c.admin.Close()
	}
	if c.container != nil {
		_ = testcontainers.TerminateContainer(c.container)
	}
}

// DB is one test's private database.
type DB struct {
	Name string
	// Owner is the non-superuser table owner: the role the engine runs as, in a deployment with one role.
	Owner *pgxpool.Pool
	// App reads and writes and owns nothing: the role a deployment with two serves as (D65).
	App *pgxpool.Pool
	// Admin is a superuser on the same database, for fixtures that must bypass
	// row-level security. Never hand it to the code under test.
	Admin *pgxpool.Pool
}

// New clones the template into a database for tb alone and drops it when tb ends.
func New(tb testing.TB) *DB {
	tb.Helper()
	return newDB(tb, func(ctx context.Context, name string) error { return shared.clone(ctx, name) })
}

// NewBare is a database with no schema in it, which the owner role may create one in: what the migration
// runner is run against. It is dropped when tb ends.
func NewBare(tb testing.TB) *DB {
	tb.Helper()
	return newDB(tb, func(ctx context.Context, name string) error {
		if _, err := shared.admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
			return err
		}
		cfg := shared.super.ConnConfig.Copy()
		cfg.Database = name
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(ctx) }()
		return grantSchema(ctx, conn)
	})
}

func newDB(tb testing.TB, create func(ctx context.Context, name string) error) *DB {
	tb.Helper()
	if shared == nil {
		tb.Fatal("pgtest: call pgtest.Main from TestMain")
	}
	ctx := tb.Context()
	name := fmt.Sprintf("t_%d", shared.seq.Add(1))
	if err := create(ctx, name); err != nil {
		tb.Fatalf("pgtest: create the database: %v", err)
	}
	owner, err := shared.pool(ctx, name, ownerRole, ownerPassword)
	if err != nil {
		tb.Fatalf("pgtest: owner pool: %v", err)
	}
	app, err := shared.pool(ctx, name, appRole, appPassword)
	if err != nil {
		owner.Close()
		tb.Fatalf("pgtest: application pool: %v", err)
	}
	admin, err := shared.pool(ctx, name, "", "")
	if err != nil {
		owner.Close()
		app.Close()
		tb.Fatalf("pgtest: admin pool: %v", err)
	}
	tb.Cleanup(func() {
		owner.Close()
		app.Close()
		admin.Close()
		_, _ = shared.admin.Exec(context.Background(),
			"DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
	})
	return &DB{Name: name, Owner: owner, App: app, Admin: admin}
}
