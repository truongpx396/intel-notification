package migrations

import (
	"context"
	"errors"
	"io/fs"

	"github.com/jackc/pgx/v5"
)

// The ways a database's schema can differ from the one a build carries.
var (
	ErrBehind     = errors.New("migrations: the database is behind this build")
	ErrAhead      = errors.New("migrations: the database is ahead of this build")
	ErrChanged    = errors.New("migrations: an applied migration is not the one this build carries")
	ErrUnrecorded = errors.New("migrations: the database has the schema but no record of it")
)

// Querier is what Check reads through.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Apply is a stub.
func Apply(ctx context.Context, conn *pgx.Conn) ([]string, error) { return apply(ctx, conn, FS) }

// Check is a stub.
func Check(ctx context.Context, db Querier) error { return check(ctx, db, FS) }

func apply(context.Context, *pgx.Conn, fs.FS) ([]string, error) { return nil, nil }

func check(context.Context, Querier, fs.FS) error { return nil }
