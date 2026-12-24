//go:build integration

package postgres

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// R-28. In a caller's transaction stricter than READ COMMITTED, a key another transaction committed
// after the caller's snapshot is a serialization failure, the ordinary one of those levels: nothing is
// written, the host can tell it by its SQLSTATE, and the transaction run again gets the replay.
func TestAKeyCommittedSinceAStricterSnapshotIsASerializationFailure(t *testing.T) {
	t.Parallel()
	for _, level := range []pgx.TxIsoLevel{pgx.RepeatableRead, pgx.Serializable} {
		t.Run(string(level), func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			ctx := t.Context()
			id := ident("w1", "u1")
			plan := planOf(1, immediate("in_app"))
			begin := func() pgx.Tx {
				tx, err := e.db.Owner.BeginTx(ctx, pgx.TxOptions{IsoLevel: level})
				if err != nil {
					t.Fatal(err)
				}
				var one int
				if err := tx.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil { // takes the snapshot
					t.Fatal(err)
				}
				return tx
			}

			tx := begin()
			first := e.persist(id, notif(id, "k"), plan) // committed after the snapshot
			_, err := e.s.PersistAndEnqueue(ctx, tx, id, notif(id, "k"), plan)
			var pg *pgconn.PgError
			if !errors.As(err, &pg) || pg.Code != "40001" {
				t.Errorf("PersistAndEnqueue = %v, want a serialization failure the caller can tell by SQLSTATE 40001", err)
			}
			_ = tx.Rollback(ctx)

			again := begin()
			defer func() { _ = again.Rollback(ctx) }()
			r, err := e.s.PersistAndEnqueue(ctx, again, id, notif(id, "k"), plan)
			if err != nil || r.Applied || r.NotificationID != first.NotificationID {
				t.Errorf("run again = %+v, %v, want the replay of %s", r, err, first.NotificationID)
			}
		})
	}
}
