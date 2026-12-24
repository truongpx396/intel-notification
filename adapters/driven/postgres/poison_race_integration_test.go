//go:build integration

package postgres_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driven/postgres"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/pgtest"
)

// tickingClock reads a microsecond later each time, as two consumers' clocks would differ: with one
// instant for both, the primary key (id, created_at) would refuse the second row by itself.
type tickingClock struct{ n atomic.Int64 }

func (c *tickingClock) Now() time.Time {
	return time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC).Add(time.Duration(c.n.Add(1)) * time.Microsecond)
}

// R-26. Two consumers that give up on one message at once park one dead letter. A trigger holds every
// insert at a lock the test has, so both calls are inside their transactions before either writes: the
// check for an earlier parking cannot see one that has not committed.
func TestPoisonParkedTwiceAtOnceIsOneDeadLetter(t *testing.T) {
	t.Parallel()
	db := pgtest.New(t)
	ctx := t.Context()
	if _, err := db.Admin.Exec(ctx, `
CREATE FUNCTION hold_poison() RETURNS trigger LANGUAGE plpgsql AS
  $$ BEGIN PERFORM pg_advisory_xact_lock_shared(4242); RETURN NEW; END $$;
CREATE TRIGGER hold_poison BEFORE INSERT ON dead_letters FOR EACH ROW EXECUTE FUNCTION hold_poison()`); err != nil {
		t.Fatal(err)
	}
	holder, err := db.Admin.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Release()
	if _, err := holder.Exec(ctx, `SELECT pg_advisory_lock(4242)`); err != nil {
		t.Fatal(err)
	}

	s := postgres.New(db.Owner, postgres.WithClock(&tickingClock{}))
	msg := domain.PoisonMessage{Realm: "alpha", Key: "NOTIFY:7", Subject: "s", Body: []byte(`{}`), Attempts: 1, Reason: "r"}
	recorded := make(chan error, 2)
	for range 2 {
		go func() { recorded <- s.RecordPoison(ctx, msg) }()
	}

	deadline := time.Now().Add(15 * time.Second)
	for waiting := 0; waiting < 2; {
		if err := db.Admin.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
		    AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d calls waiting, want both", waiting)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := holder.Exec(ctx, `SELECT pg_advisory_unlock(4242)`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-recorded; err != nil {
			t.Errorf("RecordPoison: %v", err)
		}
	}

	var parked int
	if err := db.Admin.QueryRow(ctx, `SELECT count(*) FROM dead_letters WHERE source = 'bus'`).Scan(&parked); err != nil {
		t.Fatal(err)
	}
	if parked != 1 {
		t.Errorf("%d dead letters for one message, want 1", parked)
	}
}
