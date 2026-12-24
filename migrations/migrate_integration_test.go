//go:build integration

package migrations_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"

	"github.com/truongpx396/intel-notification/internal/pgtest"
	"github.com/truongpx396/intel-notification/migrations"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m, nil)) }

// R-17. The schema is applied by a runner that records what it applied, so a database that is
// live can be brought forward and a binary can tell that one it meets is not its own.

func names(t *testing.T) []string {
	t.Helper()
	all, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil || len(all) == 0 {
		t.Fatalf("the embedded migrations: %v, %v", all, err)
	}
	slices.Sort(all)
	return all
}

// conn is one session of the owner role on db, which is what a runner is given.
func conn(t *testing.T, db *pgtest.DB) *pgx.Conn {
	t.Helper()
	c, err := db.Owner.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Release)
	return c.Conn()
}

func exec(t *testing.T, db *pgtest.DB, sql string, args ...any) {
	t.Helper()
	if _, err := db.Admin.Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func TestApplyBringsAnEmptyDatabaseToTheSchemaOnce(t *testing.T) {
	t.Parallel()
	db := pgtest.NewBare(t)
	if err := migrations.Check(t.Context(), db.Owner); !errors.Is(err, migrations.ErrBehind) {
		t.Fatalf("Check of an empty database = %v, want ErrBehind", err)
	}
	got, err := migrations.Apply(t.Context(), conn(t, db))
	if err != nil || !slices.Equal(got, names(t)) {
		t.Fatalf("Apply = %v, %v, want every migration in order", got, err)
	}
	if err := migrations.Check(t.Context(), db.Owner); err != nil {
		t.Errorf("Check after Apply = %v, want nil", err)
	}
	var owner string
	if err := db.Admin.QueryRow(t.Context(), `SELECT tableowner FROM pg_tables WHERE tablename = 'notification_outbox'`).Scan(&owner); err != nil || owner != "notify_owner" {
		t.Errorf("notification_outbox is owned by %q (%v), want the role that ran the migrations", owner, err)
	}
	again, err := migrations.Apply(t.Context(), conn(t, db))
	if err != nil || len(again) != 0 {
		t.Errorf("a second Apply = %v, %v, want nothing to do", again, err)
	}
}

func TestAnAppliedMigrationThatIsNotThisBuildsIsRefused(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, tamper string
		want         error
	}{
		{"a checksum that differs", `UPDATE notify_schema_migrations SET checksum = 'x' WHERE version = 2`, migrations.ErrChanged},
		{"a name that differs", `UPDATE notify_schema_migrations SET name = '0002_other.sql' WHERE version = 2`, migrations.ErrChanged},
		{"a version this build does not have", `INSERT INTO notify_schema_migrations (version, name, checksum) VALUES (999, '0999_x.sql', 'x')`, migrations.ErrAhead},
		{"a version that is missing", `DELETE FROM notify_schema_migrations WHERE version = 3`, migrations.ErrBehind},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := pgtest.NewBare(t)
			if _, err := migrations.Apply(t.Context(), conn(t, db)); err != nil {
				t.Fatal(err)
			}
			exec(t, db, tc.tamper)
			if err := migrations.Check(t.Context(), db.Owner); !errors.Is(err, tc.want) {
				t.Errorf("Check = %v, want %v", err, tc.want)
			}
			if !errors.Is(tc.want, migrations.ErrBehind) {
				if _, err := migrations.Apply(t.Context(), conn(t, db)); !errors.Is(err, tc.want) {
					t.Errorf("Apply = %v, want %v", err, tc.want)
				}
			}
		})
	}
}

// Two replicas that migrate at once apply each file once, and neither fails for the other.
func TestTwoRunnersApplyEachMigrationOnce(t *testing.T) {
	t.Parallel()
	db := pgtest.NewBare(t)
	type result struct {
		applied []string
		err     error
	}
	const runners = 4
	results := make(chan result, runners)
	for range runners {
		c := conn(t, db)
		go func() {
			applied, err := migrations.Apply(context.WithoutCancel(t.Context()), c)
			results <- result{applied, err}
		}()
	}
	var all []string
	for range runners {
		r := <-results
		if r.err != nil {
			t.Errorf("a runner failed: %v", r.err)
		}
		all = append(all, r.applied...)
	}
	slices.Sort(all)
	if !slices.Equal(all, names(t)) {
		t.Errorf("the runners applied %v between them, want each migration once", all)
	}
}

// A file and its record commit together: a file that fails, or whose record cannot be written, leaves
// nothing of itself, so the next run applies it whole.
func TestAFailedMigrationLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	cases := []struct{ name, second string }{
		{"a statement that fails half way", "CREATE TABLE two (n int);\nSELECT nothing_of_the_sort();"},
		// The record is taken, so writing it fails after the file has run.
		{"a record that cannot be written", "CREATE TABLE two (n int);\nINSERT INTO notify_schema_migrations (version, name, checksum) VALUES (2, 'x', 'x');"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := pgtest.NewBare(t)
			files := fstest.MapFS{
				"0001_ok.sql":  {Data: []byte("-- ok\nBEGIN;\nCREATE TABLE one (n int);\nCOMMIT;\n")},
				"0002_bad.sql": {Data: []byte("-- bad\nBEGIN;\n" + tc.second + "\nCOMMIT;\n")},
			}
			applied, err := migrations.ApplyFS(t.Context(), conn(t, db), files)
			if err == nil || !strings.Contains(err.Error(), "0002_bad.sql") || !slices.Equal(applied, []string{"0001_ok.sql"}) {
				t.Fatalf("Apply = %v, %v, want the first applied and the second named in the fault", applied, err)
			}
			var two *string
			var rows int
			if err := db.Admin.QueryRow(t.Context(), `SELECT to_regclass('two')::text, (SELECT count(*) FROM notify_schema_migrations)`).Scan(&two, &rows); err != nil {
				t.Fatal(err)
			}
			if two != nil || rows != 1 {
				t.Errorf("table two = %v, %d records, want neither the table nor a record of it", two, rows)
			}
		})
	}
}

// A schema applied by hand, or by the first boot of a database, has no record: applying the files
// over it would fail half way, so it is refused with a fault that says what it is.
func TestASchemaWithNoRecordIsNotAppliedOver(t *testing.T) {
	t.Parallel()
	db := pgtest.NewBare(t)
	sql, err := fs.ReadFile(migrations.FS, "0001_notification_core.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Admin.Exec(t.Context(), string(sql)); err != nil {
		t.Fatal(err)
	}
	if _, err := migrations.Apply(t.Context(), conn(t, db)); !errors.Is(err, migrations.ErrUnrecorded) {
		t.Errorf("Apply over an unrecorded schema = %v, want ErrUnrecorded", err)
	}
}
