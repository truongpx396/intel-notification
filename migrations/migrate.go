package migrations

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The runner (D61). notify_schema_migrations holds one row per file applied, with the file's checksum,
// so that a database can be brought forward and a binary can tell that the schema it meets is not its own.

// The ways a database's schema can differ from the one a build carries.
var (
	ErrBehind     = errors.New("migrations: the database is behind this build: run `notifyd migrate`")
	ErrAhead      = errors.New("migrations: the database is ahead of this build: a newer one migrated it")
	ErrChanged    = errors.New("migrations: an applied migration is not the one this build carries")
	ErrUnrecorded = errors.New("migrations: the database has the schema but no record of it: it was built by hand, so build it again with this runner")
)

// Querier is what Check reads through: a pool, a connection or a transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// advisoryKey names the lock that keeps two runners apart.
const advisoryKey = "intel-notification:schema-migrations"

const createRecordSQL = `
CREATE TABLE IF NOT EXISTS notify_schema_migrations (
    version    int         PRIMARY KEY,
    name       text        NOT NULL,
    checksum   text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)`

// undefinedTable is the SQLSTATE of a query of a table that does not exist.
const undefinedTable = "42P01"

// transactionControl is the line each file opens and closes its own transaction with (make lint-sql),
// which the runner does itself, so that the record commits with the schema or neither does.
var transactionControl = regexp.MustCompile(`(?m)^(BEGIN|COMMIT);[ \t]*$`)

type migration struct {
	version  int
	name     string
	checksum string
	body     string // without its BEGIN and COMMIT
}

// load reads the files of fsys in version order. A file's version is the digits it begins with.
func load(fsys fs.FS) ([]migration, error) {
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	slices.Sort(names)
	out := make([]migration, 0, len(names))
	for _, name := range names {
		digits := len(name) - len(bytes.TrimLeft([]byte(name), "0123456789"))
		version, err := strconv.Atoi(name[:digits])
		if err != nil || version < 1 {
			return nil, fmt.Errorf("migrations: %q does not begin with its version", name)
		}
		if n := len(out); n > 0 && out[n-1].version >= version {
			return nil, fmt.Errorf("migrations: %q and %q have no order between them", out[n-1].name, name)
		}
		data, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("migrations: %w", err)
		}
		// A checkout that rewrites line endings must not read as a changed migration.
		data = bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
		sum := sha256.Sum256(data)
		out = append(out, migration{version: version, name: name, checksum: hex.EncodeToString(sum[:]),
			body: transactionControl.ReplaceAllString(string(data), "")})
	}
	return out, nil
}

type record struct {
	name, checksum string
}

func records(ctx context.Context, db Querier) (map[int]record, error) {
	rows, err := db.Query(ctx, `SELECT version, name, checksum FROM notify_schema_migrations`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]record{}
	for rows.Next() {
		var v int
		var r record
		if err := rows.Scan(&v, &r.name, &r.checksum); err != nil {
			return nil, err
		}
		out[v] = r
	}
	return out, rows.Err()
}

// agrees reports whether every record is of a file of all, unchanged.
func agrees(all []migration, applied map[int]record) error {
	byVersion := make(map[int]migration, len(all))
	for _, m := range all {
		byVersion[m.version] = m
	}
	for v, r := range applied {
		m, ok := byVersion[v]
		switch {
		case !ok:
			return fmt.Errorf("%w: it has %s", ErrAhead, r.name)
		case m.name != r.name || m.checksum != r.checksum:
			return fmt.Errorf("%w: version %d is recorded as %s and this build carries %s with another checksum or name", ErrChanged, v, r.name, m.name)
		}
	}
	return nil
}

// Apply brings the database conn is a session of up to the schema this build carries, and returns the
// files it applied, in order. Each file and its record commit together, so a run that fails leaves the
// database at the last file that succeeded. It holds an advisory lock for the run, so replicas that
// migrate at once apply each file once: conn must be a session of its own, not one borrowed through a
// pooler that works by transaction. The role that runs it owns what it creates.
func Apply(ctx context.Context, conn *pgx.Conn) ([]string, error) { return apply(ctx, conn, FS) }

func apply(ctx context.Context, conn *pgx.Conn, fsys fs.FS) (done []string, err error) {
	all, err := load(fsys)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(hashtextextended($1, 0))`, advisoryKey); err != nil {
		return nil, fmt.Errorf("migrations: lock: %w", err)
	}
	defer func() {
		// The lock is the session's: it is given back even when ctx ended, or the next runner waits.
		if _, uerr := conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(hashtextextended($1, 0))`, advisoryKey); uerr != nil {
			err = errors.Join(err, fmt.Errorf("migrations: unlock: %w", uerr))
		}
	}()

	if _, err := conn.Exec(ctx, createRecordSQL); err != nil {
		return nil, fmt.Errorf("migrations: create the record: %w", err)
	}
	applied, err := records(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("migrations: read the record: %w", err)
	}
	if err := agrees(all, applied); err != nil {
		return nil, err
	}
	if len(applied) == 0 {
		var built bool
		if err := conn.QueryRow(ctx, `SELECT to_regclass('notification_outbox') IS NOT NULL`).Scan(&built); err != nil {
			return nil, fmt.Errorf("migrations: %w", err)
		}
		if built {
			return nil, ErrUnrecorded
		}
	}
	for _, m := range all {
		if _, ok := applied[m.version]; ok {
			continue
		}
		err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, m.body); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO notify_schema_migrations (version, name, checksum) VALUES ($1, $2, $3)`,
				m.version, m.name, m.checksum)
			return err
		})
		if err != nil {
			return done, fmt.Errorf("migrations: apply %s: %w", m.name, err)
		}
		done = append(done, m.name)
	}
	return done, nil
}

// Check reports whether db holds exactly the schema this build carries: ErrBehind, ErrAhead or
// ErrChanged, or nil. It reads the record and changes nothing.
func Check(ctx context.Context, db Querier) error { return check(ctx, db, FS) }

func check(ctx context.Context, db Querier, fsys fs.FS) error {
	all, err := load(fsys)
	if err != nil {
		return err
	}
	applied, err := records(ctx, db)
	var pg *pgconn.PgError
	switch {
	case errors.As(err, &pg) && pg.Code == undefinedTable:
		return fmt.Errorf("%w: it has no record of any migration", ErrBehind)
	case err != nil:
		return fmt.Errorf("migrations: read the record: %w", err)
	}
	if err := agrees(all, applied); err != nil {
		return err
	}
	for _, m := range all {
		if _, ok := applied[m.version]; !ok {
			return fmt.Errorf("%w: %s is not applied", ErrBehind, m.name)
		}
	}
	return nil
}
