//go:build integration

package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/truongpx396/intel-notification/domain"
)

// D22. A job has one runner at a time; a lapsed lease passes to another.
func TestTryLeaseJob(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	steps := []struct { // sequential on purpose: each step depends on the last
		name   string
		owner  string
		lapse  bool
		wantOK bool
	}{
		{"the first worker takes the lease", "worker-1", false, true},
		{"a second worker cannot take a live lease", "worker-2", false, false},
		{"the holder renews its own lease", "worker-1", false, true},
		{"once the lease lapses another worker takes over", "worker-2", true, true},
		{"and the former holder is now locked out", "worker-1", false, false},
	}
	for _, st := range steps {
		if st.lapse {
			if _, err := e.db.Admin.Exec(t.Context(),
				`UPDATE notify_job_leases SET lease_expires_at = now() - interval '1 second'`); err != nil {
				t.Fatal(err)
			}
		}
		ok, err := e.s.TryLeaseJob(t.Context(), "retention", st.owner, time.Minute)
		if err != nil || ok != st.wantOK {
			t.Fatalf("%s: ok=%v err=%v", st.name, ok, err)
		}
	}
}

// D50. The stale-job alarm (operations.md) reads last_started_at, so it has to say when the
// job last ran for the worker that keeps its lease as much as for one that has just taken it:
// every grant moves it, the holder's renewal included, and a refusal moves nothing. Before
// this, a renewal kept the column and the alarm fired for every healthy job. The age is made
// by backdating the column, and the test never waits for it.
func TestTryLeaseJobRecordsEveryGrantAsTheJobsLastRun(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	const job = "retention"
	startedRecently := func() bool {
		return e.count(`SELECT count(*) FROM notify_job_leases WHERE job = 'retention'
                        AND last_started_at > now() - interval '1 minute'`) == 1
	}
	backdate := func() {
		if _, err := e.db.Admin.Exec(ctx,
			`UPDATE notify_job_leases SET last_started_at = now() - interval '1 hour' WHERE job = 'retention'`); err != nil {
			t.Fatal(err)
		}
	}
	ask := func(owner string, want bool) {
		t.Helper()
		if ok, err := e.s.TryLeaseJob(ctx, job, owner, time.Minute); err != nil || ok != want {
			t.Fatalf("TryLeaseJob(%s) = %v, %v, want %v", owner, ok, err, want)
		}
	}

	// A sequence: each step starts from what the last left.
	ask("worker-1", true)
	if !startedRecently() {
		t.Fatal("the first grant did not record the job's start")
	}

	backdate()
	ask("worker-2", false) // the lease is live and worker-1's
	if startedRecently() {
		t.Fatal("a refused ask moved last_started_at: the job did not run")
	}

	ask("worker-1", true) // the holder renews, as every run of a job does
	if !startedRecently() {
		t.Fatal("the holder's renewal kept last_started_at, so the column shows the job last ran when worker-1 took it, and notify.job.stale fires for a healthy job (D50)")
	}

	backdate()
	if _, err := e.db.Admin.Exec(ctx, `UPDATE notify_job_leases SET lease_expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	ask("worker-2", true) // the lease lapsed and passed on
	if !startedRecently() {
		t.Fatal("a grant that changed the owner did not record the job's start")
	}
}

// D52. last_started_at says a worker is taking a job, and cannot say it is getting anywhere: a job
// that takes its lease and fails at every run keeps it fresh. last_finished_at says the other
// half, so FinishJob records a clean end, for the owner of the job and no one else, and nothing
// else writes it: not a grant (which begins a run) and not a take-over (the finish that was there
// is still the last time any worker finished the job). Ages are made by backdating the column.
func TestFinishJobRecordsTheCleanEndOfTheJobsOwnerAndOfNoOneElse(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	const job = "retention"
	finishedRecently := func() bool {
		return e.count(`SELECT count(*) FROM notify_job_leases WHERE job = 'retention'
                        AND last_finished_at > now() - interval '1 minute'`) == 1
	}
	neverFinished := func() bool {
		return e.count(`SELECT count(*) FROM notify_job_leases WHERE job = 'retention' AND last_finished_at IS NULL`) == 1
	}
	backdate := func() {
		e.admin(`UPDATE notify_job_leases SET last_finished_at = now() - interval '1 hour' WHERE job = 'retention'`)
	}
	finish := func(owner string) {
		t.Helper()
		if err := e.s.FinishJob(ctx, job, owner); err != nil {
			t.Fatalf("FinishJob(%s) = %v, want nil", owner, err)
		}
	}
	lease := func(owner string, want bool) {
		t.Helper()
		if ok, err := e.s.TryLeaseJob(ctx, job, owner, time.Minute); err != nil || ok != want {
			t.Fatalf("TryLeaseJob(%s) = %v, %v, want %v", owner, ok, err, want)
		}
	}

	// A sequence: each step starts from what the last left.
	finish("worker-1") // nobody has taken the job, so there is no run to have finished
	if n := e.count(`SELECT count(*) FROM notify_job_leases`); n != 0 {
		t.Fatalf("FinishJob made %d lease rows for a job no one had taken, want none", n)
	}

	lease("worker-1", true)
	if !neverFinished() {
		t.Fatal("taking a lease recorded a finish: a grant begins a run")
	}
	finish("worker-2") // the lease is worker-1's
	if !neverFinished() {
		t.Fatal("worker-2 recorded the end of a run that was worker-1's")
	}
	finish("worker-1")
	if !finishedRecently() {
		t.Fatal("the owner's finish was not recorded, so a job that works is indistinguishable from one that fails every run (D52)")
	}
	if n := e.count(`SELECT count(*) FROM notify_job_leases WHERE last_finished_at >= last_started_at`); n != 1 {
		t.Fatal("last_finished_at is before last_started_at for a run that began and then finished")
	}

	backdate()
	finish("worker-1") // the next run ends
	if !finishedRecently() {
		t.Fatal("a later finish did not move last_finished_at: it would say the job last worked at its first run")
	}

	backdate()
	lease("worker-1", true) // the next run begins
	if finishedRecently() || neverFinished() {
		t.Fatal("a renewal changed last_finished_at: only a finish writes it")
	}

	e.admin(`UPDATE notify_job_leases SET lease_expires_at = now() - interval '1 second'`)
	lease("worker-2", true) // the lease lapsed and passed on
	if finishedRecently() || neverFinished() {
		t.Fatal("a take-over changed last_finished_at: the last finish is still the last time any worker finished the job")
	}
	finish("worker-1") // the former owner, whose run was cut short
	if finishedRecently() {
		t.Fatal("the former owner recorded the end of a run after the job went to worker-2")
	}
	finish("worker-2")
	if !finishedRecently() {
		t.Fatal("the new owner's finish was not recorded")
	}

	for _, bad := range [][2]string{{"", "worker-1"}, {job, ""}} {
		if err := e.s.FinishJob(ctx, bad[0], bad[1]); err == nil {
			t.Fatalf("FinishJob(%q, %q) = nil, want an error: a job and an owner are both required", bad[0], bad[1])
		}
	}
}

// D51. IdemKeys names the keys an erasure is about to remove, so the pre-check's entries for
// them can be forgotten first. It lists one recipient's keys and no one else's, in ascending
// bytewise order whatever the database's collation (the caller's loop compares them as bytes),
// and a caller pages through them by passing back the last key it got. "B" sorts before "a" in
// bytes and after it in most locales, which is why one of the keys is "B".
func TestIdemKeys(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	u1 := ident("w1", "u1")
	// The column is given a locale-aware collation, under which "a" sorts before "B", so that the
	// order IdemKeys promises is not one the database would give anyway. The control below shows it.
	e.admin(`ALTER TABLE notify_idem ALTER COLUMN idem_key TYPE text COLLATE "en-x-icu"`)
	for _, k := range []string{"b", "a", "B", "invoice:42", "c"} {
		e.notification(u1, k)
	}
	e.notification(ident("w1", "u2"), "of-another-recipient")
	e.notification(ident("w2", "u1"), "of-another-tenant")
	want := []string{"B", "a", "b", "c", "invoice:42"}
	var localeOrder string
	if err := e.db.Admin.QueryRow(ctx, `SELECT string_agg(idem_key, ',' ORDER BY idem_key) FROM notify_idem
	                                    WHERE recipient_id = 'u1' AND tenant_id = 'w1'`).Scan(&localeOrder); err != nil {
		t.Fatal(err)
	}
	if localeOrder == "B,a,b,c,invoice:42" {
		t.Fatalf("the column's own collation already orders %q bytewise: the control has no teeth", localeOrder)
	}

	got, err := e.s.IdemKeys(ctx, u1, "", 100)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("IdemKeys = %q, %v, want %q: the recipient's keys, in bytewise order, and no one else's", got, err, want)
	}

	// Paged: each ask begins after the last key of the page before, and the end is an empty page.
	var paged []string
	after := ""
	for range 10 {
		page, err := e.s.IdemKeys(ctx, u1, after, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		if len(page) > 2 {
			t.Fatalf("a page of %d for a limit of 2", len(page))
		}
		paged = append(paged, page...)
		after = page[len(page)-1]
	}
	if !slices.Equal(paged, want) {
		t.Fatalf("paged through by two, got %q, want %q", paged, want)
	}

	if none, err := e.s.IdemKeys(ctx, ident("w1", "nobody"), "", 10); err != nil || len(none) != 0 {
		t.Fatalf("IdemKeys for a recipient with none = %q, %v, want an empty list", none, err)
	}
	if _, err := e.s.IdemKeys(ctx, u1, "", 0); err == nil {
		t.Fatal("IdemKeys with a limit of 0 succeeded: a page of nothing would never end a loop")
	}
	if _, err := e.s.IdemKeys(ctx, domain.Identity{}, "", 10); err == nil {
		t.Fatal("IdemKeys for an identity with an empty component succeeded: it cannot be scoped")
	}
}

// D11. Lowering the shard count folds rows from retired shards into live ones,
// and the rows stay claimable.
func TestRehomeShards(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	id := ident("w1", "u1")
	nid := e.notification(id, "k")
	for shard := range domain.Shard(16) {
		e.enqueue(row{id: id, notification: nid, shard: shard, channel: "c" + string(rune('a'+shard))})
	}
	if _, err := e.s.AppendDigest(t.Context(), domain.DigestMember{Identity: id, Topic: "t",
		Channel: "email", Shard: 12, NotificationID: nid}, time.Hour, 10); err != nil {
		t.Fatal(err)
	}

	moved, err := e.s.RehomeShards(t.Context(), 8)
	if err != nil || moved != 9 { // shards 8..15 in the queue, plus the digest window in 12
		t.Fatalf("moved %d rows (%v), want 9", moved, err)
	}
	if n := e.count(`SELECT count(*) FROM notification_outbox WHERE shard >= 8`) +
		e.count(`SELECT count(*) FROM digest_buffer WHERE shard >= 8`); n != 0 {
		t.Fatalf("%d rows left in retired shards", n)
	}
	claimed := 0
	for shard := range domain.Shard(8) {
		claims, err := e.s.Claim(t.Context(), shard, 10, lease)
		if err != nil {
			t.Fatal(err)
		}
		claimed += len(claims)
	}
	if claimed != 16 {
		t.Fatalf("claimed %d rows across the live shards, want all 16", claimed)
	}
	if _, err := e.s.RehomeShards(t.Context(), 0); err == nil {
		t.Fatal("a shard count of zero was accepted")
	}
}

// D21. Keys older than the window expire in batches; keys inside it are kept.
func TestExpireIdem(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	fresh := ident("w1", "fresh")
	e.notification(fresh, "fresh-key")
	for i := range 5 {
		aged := ident("w1", "aged"+string(rune('a'+i)))
		e.notification(aged, "aged-key")
		if _, err := e.db.Admin.Exec(t.Context(),
			`UPDATE notify_idem SET created_at = now() - interval '8 days' WHERE recipient_id = $1`,
			aged.Recipient.ID); err != nil {
			t.Fatal(err)
		}
	}

	window := time.Now().Add(-7 * 24 * time.Hour)
	batches := []struct{ batch, want int }{{2, 2}, {2, 2}, {2, 1}, {2, 0}}
	for i, b := range batches {
		if n, err := e.s.ExpireIdem(t.Context(), window, b.batch); err != nil || n != b.want {
			t.Fatalf("batch %d: expired %d (%v), want %d", i+1, n, err, b.want)
		}
	}
	if e.count(`SELECT count(*) FROM notify_idem WHERE idem_key = 'fresh-key'`) != 1 {
		t.Fatal("a key inside the window expired")
	}
}

// Flushed windows are deleted once their delivery has finished, never before.
func TestExpireDigests(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	window := func(recipient string) string {
		w, err := e.s.AppendDigest(ctx, member(recipient), time.Hour, 1) // max 1: sealed at once
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	finished, pending, unflushed := window("u-finished"), window("u-pending"), window("u-open")
	for _, w := range []string{finished, pending} {
		if ok, err := e.s.FlushDigest(ctx, w); err != nil || !ok {
			t.Fatalf("flush %s: ok=%v err=%v", w, ok, err)
		}
	}
	// Finish the first window's delivery; leave the second's queued.
	if _, err := e.db.Admin.Exec(ctx, `DELETE FROM notification_outbox WHERE digest_id = $1::uuid`, finished); err != nil {
		t.Fatal(err)
	}

	n, err := e.s.ExpireDigests(ctx, time.Now().Add(time.Minute), 100)
	if err != nil || n != 1 {
		t.Fatalf("expired %d windows (%v), want only the finished one", n, err)
	}
	for w, want := range map[string]int{finished: 0, pending: 1, unflushed: 1} {
		if got := e.count(`SELECT count(*) FROM digest_buffer WHERE id = $1::uuid`, w); got != want {
			t.Errorf("window %s: %d rows, want %d", w, got, want)
		}
	}
}

// D35 / NS-012. Erasure removes one recipient from every table that holds it,
// under its own scope, leaves everyone else alone, keeps the suppression and
// records the erasure by hash.
func TestErase(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	u9, u1 := ident("w1", "u9"), ident("w1", "u1")
	keep := e.notification(u1, "keep")
	nid := e.notification(u9, "erase:me")
	e.enqueue(row{id: u9, notification: nid, shard: 90, channel: "email"})
	if _, err := e.s.AppendDigest(ctx, member("u9"), time.Hour, 100); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		`INSERT INTO notification_preferences (realm, tenant_kind, tenant_id, recipient_kind, recipient_id, topic, channel, enabled)
         VALUES ('aisat', 'workspace', 'w1', 'user', 'u9', 't', 'email', false)`,
		`INSERT INTO notification_schedules (realm, tenant_kind, tenant_id, recipient_kind, recipient_id)
         VALUES ('aisat', 'workspace', 'w1', 'user', 'u9')`,
		`INSERT INTO recipient_addresses (realm, tenant_kind, tenant_id, recipient_kind, recipient_id, channel, address_key, value)
         VALUES ('aisat', 'workspace', 'w1', 'user', 'u9', 'email', 'k9', 'u9@example.com')`,
		`INSERT INTO notification_deliveries (id, notification_id, realm, tenant_kind, tenant_id, recipient_kind,
                                              recipient_id, topic, channel, address_key, outcome, attempts)
         VALUES (gen_random_uuid(), '` + nid + `', 'aisat', 'workspace', 'w1', 'user', 'u9', 't', 'sms', 'k', 'delivered', 1)`,
		`INSERT INTO dead_letters (id, realm, tenant_kind, tenant_id, recipient_kind, recipient_id, source, reason,
                                   payload, attempts, last_error)
         VALUES (gen_random_uuid(), 'aisat', 'workspace', 'w1', 'user', 'u9', 'outbox', 'max_attempts', '{}', 5, 'timeout')`,
	} {
		if _, err := e.db.Admin.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.db.Admin.Exec(ctx, `INSERT INTO channel_suppressions (realm, channel, address_hash, reason)
                                       VALUES ('aisat', 'email', $1, 'complaint')`,
		domain.SuppressionHash("email", "u9@example.com")); err != nil {
		t.Fatal(err)
	}

	counts, err := e.s.Erase(ctx, u9)
	if err != nil {
		t.Fatal(err)
	}
	// Every table that CAN hold a recipient, read from the catalog rather than
	// from erasedTables, so a table the code forgot — or one added later — fails
	// here instead of keeping personal data.
	rows, err := e.db.Admin.Query(ctx, `
SELECT c.relname FROM pg_class c
 WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p') AND NOT c.relispartition
   AND EXISTS (SELECT 1 FROM pg_attribute a
                WHERE a.attrelid = c.oid AND a.attname = 'recipient_id' AND NOT a.attisdropped)`)
	if err != nil {
		t.Fatal(err)
	}
	holders, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(holders) == 0 {
		t.Fatalf("listing tables that hold recipients: %v", err)
	}
	for _, table := range holders {
		if n := e.count(`SELECT count(*) FROM ` + pgx.Identifier{table}.Sanitize() + ` WHERE recipient_id = 'u9'`); n != 0 {
			t.Errorf("%s: %d rows of u9 remain after erasure", table, n)
		}
		if counts[table] != 1 {
			t.Errorf("%s: erasure reported %d rows, want the 1 fixture row", table, counts[table])
		}
	}
	if e.count(`SELECT count(*) FROM notifications WHERE id = $1::uuid`, keep) != 1 {
		t.Error("erasing u9 touched u1's notification")
	}
	if e.count(`SELECT count(*) FROM channel_suppressions WHERE reason = 'complaint'`) != 1 {
		t.Error("the complaint suppression did not survive; u9 would be mailed again")
	}
	if e.count(`SELECT count(*) FROM erasure_requests WHERE subject_hash = $1`, domain.SubjectHash(u9)) != 1 {
		t.Error("the erasure was not recorded by the identity's hash")
	}
	if _, err := e.s.Erase(ctx, domain.Identity{Realm: "aisat"}); err == nil {
		t.Error("an identity with empty components was accepted")
	}
}

// D17. Provisioning creates each missing monthly partition once, and every new
// notifications partition carries the recipient-scope policy — so reading it by
// name, unscoped, as the owner, shows nothing.
func TestEnsurePartitions(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	from := time.Date(2031, 1, 10, 0, 0, 0, 0, time.UTC)

	created, err := e.s.EnsurePartitions(ctx, from, 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"notifications_2031m01", "notification_deliveries_2031m01", "dead_letters_2031m01",
		"notifications_2031m02", "notification_deliveries_2031m02", "dead_letters_2031m02",
	}
	if len(created) != len(want) {
		t.Fatalf("created %v, want %v", created, want)
	}
	for i := range want {
		if created[i] != want[i] {
			t.Fatalf("created %v, want %v", created, want)
		}
	}
	if again, err := e.s.EnsurePartitions(ctx, from, 2); err != nil || len(again) != 0 {
		t.Fatalf("a second run created %v (%v); provisioning must be idempotent", again, err)
	}

	for _, p := range []string{"notifications_2031m01", "notifications_2031m02"} {
		if n := e.count(`
SELECT count(*) FROM pg_class c
 WHERE c.oid = $1::regclass AND c.relrowsecurity AND c.relforcerowsecurity
   AND EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid AND p.polname = 'recipient_scope')`, p); n != 1 {
			t.Errorf("%s lacks the forced recipient_scope policy", p)
		}
	}

	if _, err := e.db.Admin.Exec(ctx, `
INSERT INTO notifications (id, realm, tenant_kind, tenant_id, recipient_kind, recipient_id, topic, idem_key, created_at)
VALUES (gen_random_uuid(), 'aisat', 'workspace', 'w1', 'user', 'u1', 't', 'k', '2031-01-20')`); err != nil {
		t.Fatalf("insert into a provisioned month: %v", err)
	}
	var visible int
	if err := e.db.Owner.QueryRow(ctx, `SELECT count(*) FROM notifications_2031m01`).Scan(&visible); err != nil {
		t.Fatal(err)
	}
	if visible != 0 {
		t.Fatalf("the owner read %d rows of a new partition without a scope", visible)
	}
}

// scopePredicate is recipient_scope's USING clause as notify_apply_recipient_scope
// writes it. Cases that recreate the policy with one thing changed use it, so
// the one change is the only difference.
const scopePredicate = `
    realm          = current_setting('notify.realm', true)
AND tenant_kind    = current_setting('notify.tenant_kind', true)
AND tenant_id      = current_setting('notify.tenant_id', true)
AND recipient_kind = current_setting('notify.recipient_kind', true)
AND recipient_id   = current_setting('notify.recipient_id', true)`

// NR-022, D17, D33. CheckPartitions reads, from the catalog alone, what the two
// partition alarms fire on: a month, this one or the next, that a
// range-partitioned table has no partition for, so inserts dated in it fail;
// and notifications or a partition of it that recipient scoping does not hold
// on, so reading it by name shows every recipient's rows. The months are 2031's,
// clear of the partitions the template carries for the current month.
func TestCheckPartitions(t *testing.T) {
	t.Parallel()
	mar := time.Date(2031, 3, 1, 0, 0, 0, 0, time.UTC)
	apr := time.Date(2031, 4, 1, 0, 0, 0, 0, time.UTC)
	may := time.Date(2031, 5, 1, 0, 0, 0, 0, time.UTC)
	midMarch := time.Date(2031, 3, 17, 13, 0, 0, 0, time.UTC)
	const (
		n  = "notifications"
		nd = "notification_deliveries"
		dl = "dead_letters"
	)
	gap := func(table string, month time.Time) domain.PartitionGap {
		return domain.PartitionGap{Table: table, Month: month}
	}
	recreate := func(partition, policy string) []string {
		return []string{
			`DROP POLICY recipient_scope ON ` + partition,
			`CREATE POLICY recipient_scope ON ` + partition + ` ` + policy,
		}
	}

	cases := []struct {
		name      string
		zone      string    // the database's session time zone, set before any connection
		provision bool      // EnsurePartitions for March and April 2031 first
		setup     []string  // then these, as the superuser
		at        time.Time // zero: mid-March
		want      domain.PartitionHealth
	}{
		// Missing.
		{name: "every table has this month and the next", provision: true},
		{name: "nothing provisioned: every table misses both months",
			want: domain.PartitionHealth{Missing: []domain.PartitionGap{
				gap(n, mar), gap(nd, mar), gap(dl, mar), gap(n, apr), gap(nd, apr), gap(dl, apr)}}},
		{name: "next month missing from one table", provision: true,
			setup: []string{`DROP TABLE dead_letters_2031m04`},
			want:  domain.PartitionHealth{Missing: []domain.PartitionGap{gap(dl, apr)}}},
		{name: "this month missing from one table", provision: true,
			setup: []string{`DROP TABLE notification_deliveries_2031m03`},
			want:  domain.PartitionHealth{Missing: []domain.PartitionGap{gap(nd, mar)}}},
		{name: "a month split across two partitions is covered", provision: true,
			setup: []string{
				`DROP TABLE notifications_2031m03`,
				`CREATE TABLE notifications_2031m03a PARTITION OF notifications
                     FOR VALUES FROM ('2031-03-01 00:00+00') TO ('2031-03-16 00:00+00')`,
				`CREATE TABLE notifications_2031m03b PARTITION OF notifications
                     FOR VALUES FROM ('2031-03-16 00:00+00') TO ('2031-04-01 00:00+00')`,
				`SELECT notify_apply_recipient_scope('notifications_2031m03a')`,
				`SELECT notify_apply_recipient_scope('notifications_2031m03b')`,
			}},
		{name: "half a month is missing", provision: true,
			setup: []string{
				`DROP TABLE notifications_2031m03`,
				`CREATE TABLE notifications_2031m03a PARTITION OF notifications
                     FOR VALUES FROM ('2031-03-01 00:00+00') TO ('2031-03-16 00:00+00')`,
				`SELECT notify_apply_recipient_scope('notifications_2031m03a')`,
			},
			want: domain.PartitionHealth{Missing: []domain.PartitionGap{gap(n, mar)}}},
		{name: "one partition spanning several months covers each", provision: true,
			setup: []string{
				`DROP TABLE notification_deliveries_2031m03`,
				`DROP TABLE notification_deliveries_2031m04`,
				`CREATE TABLE notification_deliveries_2031h1 PARTITION OF notification_deliveries
                     FOR VALUES FROM ('2031-01-01 00:00+00') TO ('2031-07-01 00:00+00')`,
			}},
		{name: "an unbounded upper bound is read", provision: true,
			setup: []string{
				`DROP TABLE dead_letters_2031m03`,
				`DROP TABLE dead_letters_2031m04`,
				`CREATE TABLE dead_letters_from_2031 PARTITION OF dead_letters
                     FOR VALUES FROM ('2031-01-01 00:00+00') TO (MAXVALUE)`,
			}},
		{name: "an unbounded lower bound is read",
			at: time.Date(2020, 5, 10, 0, 0, 0, 0, time.UTC),
			setup: []string{
				`CREATE TABLE notifications_to_2021 PARTITION OF notifications
                     FOR VALUES FROM (MINVALUE) TO ('2021-01-01 00:00+00')`,
				`SELECT notify_apply_recipient_scope('notifications_to_2021')`,
				`CREATE TABLE notification_deliveries_to_2021 PARTITION OF notification_deliveries
                     FOR VALUES FROM (MINVALUE) TO ('2021-01-01 00:00+00')`,
				`CREATE TABLE dead_letters_to_2021 PARTITION OF dead_letters
                     FOR VALUES FROM (MINVALUE) TO ('2021-01-01 00:00+00')`,
			}},
		{name: "bounds are read in any session time zone", zone: "Pacific/Pago_Pago", provision: true},
		{name: "a default partition is not coverage", provision: true,
			setup: []string{
				`DROP TABLE dead_letters_2031m03`,
				`CREATE TABLE dead_letters_default PARTITION OF dead_letters DEFAULT`,
			},
			want: domain.PartitionHealth{Missing: []domain.PartitionGap{gap(dl, mar)}}},
		{name: "a detached partition is missing although its table remains", provision: true,
			setup: []string{`ALTER TABLE notification_deliveries DETACH PARTITION notification_deliveries_2031m04`},
			want:  domain.PartitionHealth{Missing: []domain.PartitionGap{gap(nd, apr)}}},
		{name: "a table with no partitions at all", provision: true,
			setup: []string{`
DO $$
DECLARE r record;
BEGIN
    FOR r IN SELECT inhrelid::regclass AS p FROM pg_inherits WHERE inhparent = 'dead_letters'::regclass
    LOOP
        EXECUTE format('ALTER TABLE dead_letters DETACH PARTITION %s', r.p);
    END LOOP;
END $$`},
			want: domain.PartitionHealth{Missing: []domain.PartitionGap{gap(dl, mar), gap(dl, apr)}}},
		{name: "the month is the UTC month", provision: true,
			// 22:00 on 31 March at UTC-5 is already April in UTC, so the months are April and May.
			at: time.Date(2031, 3, 31, 22, 0, 0, 0, time.FixedZone("UTC-5", -5*60*60)),
			want: domain.PartitionHealth{Missing: []domain.PartitionGap{
				gap(n, may), gap(nd, may), gap(dl, may)}}},

		// Unscoped.
		{name: "a partition created by hand without the scope", provision: true,
			setup: []string{`CREATE TABLE notifications_2031m05 PARTITION OF notifications
                                 FOR VALUES FROM ('2031-05-01 00:00+00') TO ('2031-06-01 00:00+00')`},
			want: domain.PartitionHealth{Unscoped: []string{"notifications_2031m05"}}},
		{name: "row-level security enabled but not forced", provision: true,
			setup: []string{`ALTER TABLE notifications_2031m03 NO FORCE ROW LEVEL SECURITY`},
			want:  domain.PartitionHealth{Unscoped: []string{"notifications_2031m03"}}},
		{name: "row-level security disabled", provision: true,
			setup: []string{`ALTER TABLE notifications_2031m04 DISABLE ROW LEVEL SECURITY`},
			want:  domain.PartitionHealth{Unscoped: []string{"notifications_2031m04"}}},
		{name: "the parent not forced", provision: true,
			setup: []string{`ALTER TABLE notifications NO FORCE ROW LEVEL SECURITY`},
			want:  domain.PartitionHealth{Unscoped: []string{"notifications"}}},
		{name: "the scope policy dropped from a bootstrap partition", provision: true,
			setup: []string{`DROP POLICY recipient_scope ON notifications_2026m09`},
			want:  domain.PartitionHealth{Unscoped: []string{"notifications_2026m09"}}},
		{name: "the scope policy recreated as it was", provision: true,
			setup: recreate("notifications_2031m03", `USING (`+scopePredicate+`)`)},
		{name: "a looser predicate", provision: true,
			setup: recreate("notifications_2031m03", `USING (realm = current_setting('notify.realm', true))`),
			want:  domain.PartitionHealth{Unscoped: []string{"notifications_2031m03"}}},
		{name: "a looser check on writes", provision: true,
			setup: recreate("notifications_2031m03", `USING (`+scopePredicate+`) WITH CHECK (true)`),
			want:  domain.PartitionHealth{Unscoped: []string{"notifications_2031m03"}}},
		{name: "the scope for reads only", provision: true,
			setup: recreate("notifications_2031m03", `FOR SELECT USING (`+scopePredicate+`)`),
			want:  domain.PartitionHealth{Unscoped: []string{"notifications_2031m03"}}},
		{name: "the scope restrictive, with no permissive policy", provision: true,
			setup: recreate("notifications_2031m03", `AS RESTRICTIVE USING (`+scopePredicate+`)`),
			want:  domain.PartitionHealth{Unscoped: []string{"notifications_2031m03"}}},
		{name: "another permissive policy widens the scope", provision: true,
			setup: []string{`CREATE POLICY peek ON notifications_2031m03 FOR SELECT USING (true)`},
			want:  domain.PartitionHealth{Unscoped: []string{"notifications_2031m03"}}},
		{name: "another restrictive policy only narrows it", provision: true,
			setup: []string{`CREATE POLICY narrow ON notifications_2031m03 AS RESTRICTIVE USING (topic <> 'hidden')`}},
		{name: "an unscoped partition of a partition", provision: true,
			setup: []string{
				`DROP TABLE notifications_2031m04`,
				`CREATE TABLE notifications_2031m04 PARTITION OF notifications
                     FOR VALUES FROM ('2031-04-01 00:00+00') TO ('2031-05-01 00:00+00')
                     PARTITION BY RANGE (created_at)`,
				`SELECT notify_apply_recipient_scope('notifications_2031m04')`,
				`CREATE TABLE notifications_2031m04_all PARTITION OF notifications_2031m04
                     FOR VALUES FROM ('2031-04-01 00:00+00') TO ('2031-05-01 00:00+00')`,
			},
			want: domain.PartitionHealth{Unscoped: []string{"notifications_2031m04_all"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			ctx := t.Context()
			if c.zone != "" {
				if _, err := e.db.Admin.Exec(ctx, `ALTER DATABASE `+pgx.Identifier{e.db.Name}.Sanitize()+
					` SET TimeZone = '`+c.zone+`'`); err != nil {
					t.Fatal(err)
				}
			}
			if c.provision {
				if _, err := e.s.EnsurePartitions(ctx, mar, 2); err != nil {
					t.Fatal(err)
				}
			}
			for _, sql := range c.setup {
				if _, err := e.db.Admin.Exec(ctx, sql); err != nil {
					t.Fatalf("setup %q: %v", sql, err)
				}
			}
			at := c.at
			if at.IsZero() {
				at = midMarch
			}

			got, err := e.s.CheckPartitions(ctx, at)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.EqualFunc(got.Missing, c.want.Missing, func(a, b domain.PartitionGap) bool {
				return a.Table == b.Table && a.Month.Equal(b.Month)
			}) {
				t.Errorf("missing %v, want %v", got.Missing, c.want.Missing)
			}
			if !slices.Equal(got.Unscoped, c.want.Unscoped) {
				t.Errorf("unscoped %v, want %v", got.Unscoped, c.want.Unscoped)
			}
		})
	}
}

// NR-022, D33. A completed broadcast is deleted once it finished before the cutoff, in
// batches; one that is pending is never deleted, however old, and one inside the window
// is kept. The broadcast table is not row-level scoped (it holds no recipient), so the
// store runs this as the worker, with no scope.
func TestExpireBroadcasts(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	insert := func(key, status string, completed *time.Time) {
		t.Helper()
		e.admin(`
INSERT INTO notification_broadcasts (realm, tenant_kind, tenant_id, idem_key, audience, request, status, completed_at, created_at)
VALUES ('aisat', 'workspace', 'w1', $1, 'everyone', '{}'::jsonb, $2, $3, '2026-06-01')`, key, status, completed)
	}
	old, recent := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	cutoff := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	for _, k := range []string{"old-1", "old-2", "old-3"} {
		insert(k, "completed", &old)
	}
	insert("recent", "completed", &recent)
	insert("at-the-cutoff", "completed", &cutoff) // not older than the cutoff, so it stays
	insert("pending-and-ancient", "pending", nil)

	batches := []struct{ batch, want int }{{2, 2}, {2, 1}, {2, 0}}
	for i, b := range batches {
		if n, err := e.s.ExpireBroadcasts(t.Context(), cutoff, b.batch); err != nil || n != b.want {
			t.Fatalf("batch %d: expired %d (%v), want %d", i+1, n, err, b.want)
		}
	}
	for key, want := range map[string]int{"old-1": 0, "old-2": 0, "old-3": 0, "recent": 1, "at-the-cutoff": 1, "pending-and-ancient": 1} {
		if got := e.count(`SELECT count(*) FROM notification_broadcasts WHERE idem_key = $1`, key); got != want {
			t.Errorf("broadcast %s: %d rows, want %d", key, got, want)
		}
	}
}

// storeWith is a store over a pool of its own, whose every session has been given the
// settings, so a reading of "the connected role's" timeouts is of connections that have
// them. ALTER ROLE ... IN DATABASE reaches only this test's database, which every test
// has to itself, so no other test's role is touched.
func (e *env) storeWith(settings ...string) *Store {
	e.t.Helper()
	role := e.db.Owner.Config().ConnConfig.User
	for _, s := range settings {
		e.admin(`ALTER ROLE ` + pgx.Identifier{role}.Sanitize() + ` IN DATABASE ` + pgx.Identifier{e.db.Name}.Sanitize() + ` SET ` + s)
	}
	pool, err := pgxpool.NewWithConfig(e.t.Context(), e.db.Owner.Config().Copy())
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(pool.Close)
	return New(pool, WithClock(e.clock))
}

// The age that matters is the oldest transaction's, not the newest's or an average (D49). The
// two transactions begin 250 ms apart by the database's own clock, which no fake clock can move
// (pg_sleep is the wait, and nothing here sleeps in Go), so the reading is at least that old when
// the oldest is read and about nothing when the youngest is.
func TestDatabaseConditionsReadsTheOldestTransactionNotTheNewest(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	first, err := e.db.Owner.BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Rollback(t.Context()) }()
	if _, err := first.Exec(t.Context(), `SELECT count(*) FROM notification_outbox`); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Exec(t.Context(), `SELECT pg_sleep(0.25)`); err != nil {
		t.Fatal(err)
	}
	second, err := e.db.Owner.BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Rollback(t.Context()) }()
	if _, err := second.Exec(t.Context(), `SELECT count(*) FROM notification_outbox`); err != nil {
		t.Fatal(err)
	}

	c, err := e.storeWith().DatabaseConditions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if c.OldestTransactionAge < 200*time.Millisecond {
		t.Fatalf("OldestTransactionAge = %v with one transaction 250ms older than the other, want at least 200ms: the oldest is the one that pins vacuum longest", c.OldestTransactionAge)
	}
}

// A role that is neither a superuser nor the owner can still see every session if it is a member of
// pg_read_all_stats, and the reading must say so (D49). The role is made for the test and dropped
// after it, because roles are cluster-wide and the shared owner must not be granted anything.
func TestDatabaseConditionsSeesEverySessionThroughPgReadAllStats(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	role := fmt.Sprintf("stats_reader_%d", rand.Uint32())
	quoted := pgx.Identifier{role}.Sanitize()
	e.admin(`CREATE ROLE ` + quoted + ` LOGIN PASSWORD 'reader' NOSUPERUSER NOBYPASSRLS`)
	t.Cleanup(func() { _, _ = e.db.Admin.Exec(context.Background(), `DROP ROLE IF EXISTS `+quoted) })
	pool := func() *Store {
		t.Helper()
		cfg := e.db.Owner.Config().Copy()
		cfg.ConnConfig.User, cfg.ConnConfig.Password = role, "reader"
		p, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		return New(p, WithClock(e.clock))
	}

	before, err := pool().DatabaseConditions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if before.SeesAllSessions {
		t.Fatal("a role that is neither a superuser nor a member of pg_read_all_stats is reported as seeing every session")
	}
	e.admin(`GRANT pg_read_all_stats TO ` + quoted)
	after, err := pool().DatabaseConditions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !after.SeesAllSessions {
		t.Fatal("a member of pg_read_all_stats is reported as not seeing every session, and the preflight would warn about a blindness it does not have")
	}
}

// Only a client backend is a transaction for an operator to end (D49): the other backends that
// hold a snapshot are the server's own, and an autovacuum worker, which is vacuum doing its job,
// must not be reported as the transaction that is pinning it. No test can make an autovacuum
// worker appear and stay on demand, so the query is run, unchanged, against rows made for it:
// a table named pg_stat_activity in a schema that this test database's owner searches before
// pg_catalog (the role's own default, set for this database alone, which is dropped with it).
// The first case is the control: a client backend in the same table is read, so a reading of
// zero for a worker is the filter at work and not a table the query never looked at.
func TestDatabaseConditionsCountsOnlyClientBackends(t *testing.T) {
	t.Parallel()
	const (
		hour   = time.Hour
		tenMin = 10 * time.Minute
	)
	type backend struct {
		kind string
		age  time.Duration
	}
	for _, tc := range []struct {
		name string
		rows []backend
		want time.Duration // the age read, to within a minute: the rows are made a moment before they are read
	}{
		{"a client backend is counted (the control)", []backend{{"client backend", tenMin}}, tenMin},
		{"an autovacuum worker is not", []backend{{"autovacuum worker", hour}}, 0},
		{"a walsender is not", []backend{{"walsender", hour}}, 0},
		{"a background worker is not", []backend{{"background worker", hour}}, 0},
		{"a worker older than a client does not hide the client", []backend{{"autovacuum worker", hour}, {"client backend", tenMin}}, tenMin},
		{"of two clients the older is read", []backend{{"client backend", tenMin}, {"client backend", 2 * tenMin}}, 2 * tenMin},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			owner := pgx.Identifier{e.db.Owner.Config().ConnConfig.User}.Sanitize()
			e.admin(`CREATE SCHEMA shadow_catalog`)
			e.admin(`CREATE TABLE shadow_catalog.pg_stat_activity (
			             datname name, pid int, backend_type text,
			             xact_start timestamptz, backend_xmin xid, backend_xid xid)`)
			e.admin(`GRANT USAGE ON SCHEMA shadow_catalog TO ` + owner)
			e.admin(`GRANT SELECT ON shadow_catalog.pg_stat_activity TO ` + owner)
			for i, b := range tc.rows {
				// A snapshot, so that only the kind of backend can keep a row out of the count.
				e.admin(`INSERT INTO shadow_catalog.pg_stat_activity
				         VALUES (current_database(), $1, $2, clock_timestamp() - $3::bigint * interval '1 microsecond', '700'::xid, NULL)`,
					900000+i, b.kind, b.age.Microseconds())
			}

			c, err := e.storeWith(`search_path = shadow_catalog, pg_catalog, public`).DatabaseConditions(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if d := c.OldestTransactionAge - tc.want; d < 0 || d > time.Minute {
				t.Fatalf("OldestTransactionAge = %v, want %v (to within a minute) for backends %+v: only a client backend is a transaction to end",
					c.OldestTransactionAge, tc.want, tc.rows)
			}
		})
	}
}

// NR-037, D38. DatabaseConditions reads what the queue depends on and judges none of it.
// The domain's AssessDatabase is the judge (TestAssessDatabase); this is that the
// reading is true.
func TestDatabaseConditionsReadsTheRolesTimeoutsAndTheServersSizing(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	plain := e.storeWith()
	c, err := plain.DatabaseConditions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if c.IdleInTransactionTimeout != 0 || c.StatementTimeout != 0 {
		t.Fatalf("timeouts = %v and %v for a role with none, want off (zero)", c.IdleInTransactionTimeout, c.StatementTimeout)
	}
	if c.MaxWALSize < 32<<20 {
		t.Fatalf("MaxWALSize = %d, want the server's max_wal_size in bytes (at least its 32 MiB minimum)", c.MaxWALSize)
	}
	if d := time.Since(c.At); d < -time.Minute || d > time.Minute {
		t.Fatalf("At = %v, want the database's clock, which is now", c.At)
	}

	set := e.storeWith("idle_in_transaction_session_timeout = '30s'", "statement_timeout = '45s'")
	c, err = set.DatabaseConditions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if c.IdleInTransactionTimeout != 30*time.Second || c.StatementTimeout != 45*time.Second {
		t.Fatalf("timeouts = %v and %v, want 30s and 45s as the role has them", c.IdleInTransactionTimeout, c.StatementTimeout)
	}
}

// A transaction pins vacuum when it holds a snapshot or has an id, and not merely by
// being open: a read-committed session idle in a transaction holds neither between
// statements, so it is not what the alarm is for, and reporting it would cry wolf at every
// host that keeps a connection in a transaction for a moment.
func TestDatabaseConditionsReportsTheAgeOfATransactionThatPinsVacuum(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		open func(*testing.T, *env) pgx.Tx
		pins bool
	}{
		{"no transaction is open", nil, false},
		{"a repeatable-read transaction holds its snapshot", func(t *testing.T, e *env) pgx.Tx {
			t.Helper()
			tx, err := e.db.Owner.BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(t.Context(), `SELECT count(*) FROM notification_outbox`); err != nil {
				t.Fatal(err)
			}
			return tx
		}, true},
		{"a read-committed transaction with an id holds it", func(t *testing.T, e *env) pgx.Tx {
			t.Helper()
			tx, err := e.db.Owner.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(t.Context(), `SELECT txid_current()`); err != nil {
				t.Fatal(err)
			}
			return tx
		}, true},
		{"a read-committed transaction idle between statements pins nothing", func(t *testing.T, e *env) pgx.Tx {
			t.Helper()
			tx, err := e.db.Owner.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(t.Context(), `SELECT 1`); err != nil {
				t.Fatal(err)
			}
			return tx
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t).with(t)
			if tc.open != nil {
				tx := tc.open(t, e)
				defer func() { _ = tx.Rollback(t.Context()) }()
			}
			c, err := e.storeWith().DatabaseConditions(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if tc.pins && c.OldestTransactionAge <= 0 {
				t.Fatalf("OldestTransactionAge = %v with a transaction pinning vacuum, want its age", c.OldestTransactionAge)
			}
			if !tc.pins && c.OldestTransactionAge != 0 {
				t.Fatalf("OldestTransactionAge = %v, want zero: nothing here pins vacuum", c.OldestTransactionAge)
			}
		})
	}
}

// The role that cannot see other roles' sessions says so, so a clean reading is not
// taken for a clean database; one that can, does not.
func TestDatabaseConditionsSaysWhetherTheRoleCanSeeOtherSessions(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	owner, err := e.storeWith().DatabaseConditions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if owner.SeesAllSessions {
		t.Fatal("the non-superuser owner is reported as seeing every session")
	}
	super, err := New(e.db.Admin, WithClock(e.clock)).DatabaseConditions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !super.SeesAllSessions {
		t.Fatal("a superuser is reported as not seeing every session")
	}
}

// The WAL counter moves with writes, and a checkpoint the command asked for is counted
// as requested, not as timed: the preflight alarms on requested checkpoints.
func TestDatabaseConditionsCountsTheWALAndTheCheckpointsItsWritesCause(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := e.storeWith()
	before, err := s.DatabaseConditions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if before.WALBytes <= 0 {
		t.Fatalf("WALBytes = %d, want the WAL the server has written", before.WALBytes)
	}
	for i := range 20 {
		e.notification(ident("w1", "u"+string(rune('a'+i))), "wal")
	}
	e.admin(`CHECKPOINT`)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for {
		after, err := s.DatabaseConditions(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if after.WALBytes < before.WALBytes {
			t.Fatalf("WALBytes went from %d to %d with writes between", before.WALBytes, after.WALBytes)
		}
		if after.CheckpointsRequested > before.CheckpointsRequested {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("CheckpointsRequested stayed at %d for 15s after a CHECKPOINT: the statistics read are not the checkpointer's requested count",
				before.CheckpointsRequested)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// R-02: the queue's depth is read per shard, for the gauge an operator watches a backlog by.
// A shard with nothing waiting is absent.
func TestQueueDepthIsReadPerShard(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	for _, shard := range []int{4, 4, 1} {
		if _, err := e.db.Admin.Exec(t.Context(), `
INSERT INTO notification_outbox (digest_id, realm, tenant_kind, tenant_id, recipient_kind, recipient_id, topic, channel, shard)
VALUES (gen_random_uuid(), 'aisat', 'workspace', 'w1', 'user', 'u1', 't', 'email', $1)`, shard); err != nil {
			t.Fatal(err)
		}
	}
	depth, err := e.storeWith().QueueDepth(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	want := map[domain.Shard]int64{1: 1, 4: 2}
	if !maps.Equal(depth, want) {
		t.Fatalf("QueueDepth = %v, want %v", depth, want)
	}
}

// D35. An inline broadcast list names every one of its recipients, and erasure removes the
// one it is asked about from it. The expander pages that list by offset, so the offset is
// moved back by what was removed before it, and a page in flight loses its lease: it was
// read from the list as it was.
func TestEraseRemovesTheRecipientFromBroadcastLists(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	rec := func(id string) domain.Recipient { return domain.Recipient{Kind: "user", ID: id} }
	list := []domain.Recipient{rec("u1"), rec("u9"), rec("u2"), rec("u3"), rec("u4")}
	for _, b := range []struct{ tenant, key string }{{"w1", "live"}, {"w2", "other-tenant"}} {
		if _, err := e.s.CreateBroadcast(ctx, "aisat", domain.BroadcastRequest{
			Tenant: domain.Tenant{Kind: "workspace", ID: b.tenant}, Recipients: list, Topic: "t", IdemKey: b.key,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// One page of w1's broadcast is in flight, having started at offset 2 of the list.
	if _, err := e.db.Admin.Exec(ctx, `UPDATE notification_broadcasts SET cursor = '2' WHERE idem_key = 'live'`); err != nil {
		t.Fatal(err)
	}
	job, err := e.s.LeaseBroadcast(ctx, time.Hour)
	if err != nil || job == nil || job.Request.IdemKey != "live" {
		t.Fatalf("LeaseBroadcast = %+v, %v", job, err)
	}

	counts, err := e.s.Erase(ctx, ident("w1", "u9"))
	if err != nil {
		t.Fatal(err)
	}
	if counts["notification_broadcasts"] != 1 {
		t.Errorf("erasure reported %d broadcasts rewritten, want 1", counts["notification_broadcasts"])
	}
	var ids, cursor, otherTenant string
	read := `SELECT string_agg(r ->> 'id', ',' ORDER BY n), b.cursor FROM notification_broadcasts b,
                    jsonb_array_elements(b.recipients) WITH ORDINALITY x(r, n)
              WHERE b.idem_key = $1 GROUP BY b.cursor`
	if err := e.db.Admin.QueryRow(ctx, read, "live").Scan(&ids, &cursor); err != nil {
		t.Fatal(err)
	}
	if ids != "u1,u2,u3,u4" {
		t.Errorf("recipients = %q, want u9 gone and the order kept", ids)
	}
	if cursor != "1" {
		t.Errorf("cursor = %q, want 1: the offset of u2, where the page in flight began", cursor)
	}
	if err := e.db.Admin.QueryRow(ctx, read, "other-tenant").Scan(&otherTenant, &cursor); err != nil {
		t.Fatal(err)
	}
	if otherTenant != "u1,u9,u2,u3,u4" {
		t.Errorf("the other tenant's list = %q: erasing w1's u9 reached into w2", otherTenant)
	}
	if err := e.s.CommitBroadcastPage(ctx, *job, nil, "4", false); !errors.Is(err, domain.ErrBroadcastLeaseLost) {
		t.Errorf("committing the page that was in flight = %v, want ErrBroadcastLeaseLost: it was read from the list that named u9", err)
	}
}

// D35. A broadcast that is complete has no further use for its list, so it is not kept until
// the row expires.
func TestACompletedBroadcastKeepsNoRecipients(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	if _, err := e.s.CreateBroadcast(ctx, "aisat", domain.BroadcastRequest{
		Tenant: domain.Tenant{Kind: "workspace", ID: "w1"}, Topic: "t", IdemKey: "done",
		Recipients: []domain.Recipient{{Kind: "user", ID: "u1"}},
	}); err != nil {
		t.Fatal(err)
	}
	job, err := e.s.LeaseBroadcast(ctx, time.Hour)
	if err != nil || job == nil {
		t.Fatalf("LeaseBroadcast = %+v, %v", job, err)
	}
	if err := e.s.CommitBroadcastPage(ctx, *job, nil, "1", true); err != nil {
		t.Fatal(err)
	}
	if n := e.count(`SELECT jsonb_array_length(recipients) FROM notification_broadcasts WHERE idem_key = 'done'`); n != 0 {
		t.Errorf("%d recipients kept on a completed broadcast, want none", n)
	}
}

// D35. A message the bus gave up on names a person in its body. When the body can be read
// that far, the dead letter carries them, and erasure removes it.
func TestEraseRemovesPoisonThatNamesTheRecipient(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	poison := func(key, recipient string) domain.PoisonMessage {
		return domain.PoisonMessage{
			Realm: "aisat", Key: key, Subject: "notify.ingest.aisat.0123456789abcdef", Reason: "idem_key is required", Attempts: 1,
			Body:   []byte(`{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"` + recipient + `"}}`),
			Tenant: domain.Tenant{Kind: "workspace", ID: "w1"}, Recipient: domain.Recipient{Kind: "user", ID: recipient},
		}
	}
	for _, m := range []domain.PoisonMessage{poison("NOTIFY:1", "u9"), poison("NOTIFY:2", "u1")} {
		if err := e.s.RecordPoison(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	counts, err := e.s.Erase(ctx, ident("w1", "u9"))
	if err != nil {
		t.Fatal(err)
	}
	if counts["dead_letters"] != 1 {
		t.Errorf("erasure reported %d dead letters, want 1", counts["dead_letters"])
	}
	if n := e.count(`SELECT count(*) FROM dead_letters WHERE payload::text LIKE '%u9%' OR recipient_id = 'u9'`); n != 0 {
		t.Errorf("%d dead letters still name u9", n)
	}
	if n := e.count(`SELECT count(*) FROM dead_letters WHERE recipient_id = 'u1'`); n != 1 {
		t.Errorf("%d dead letters of u1, want the 1 it was not asked to erase", n)
	}
}

// R-18, D65. Only partitions need an owner: a store that serves as a role which owns nothing makes and drops
// them through the owner's pool, and everything it writes, into a month made after it was granted anything,
// the application role may write.
func TestPartitionsAreMadeAndDroppedAsTheOwner(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	at := time.Date(2031, 3, 15, 0, 0, 0, 0, time.UTC)
	alone := New(e.db.App, WithClock(e.clock))
	var pgErr *pgconn.PgError
	if _, err := alone.EnsurePartitions(ctx, at, 1); !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Fatalf("EnsurePartitions with the application role's pool alone = %v, want it refused (42501): it owns nothing", err)
	}
	serving := New(e.db.App, WithClock(e.clock), WithOwnerPool(e.db.Owner))
	created, err := serving.EnsurePartitions(ctx, at, 1)
	if err != nil || len(created) != 3 {
		t.Fatalf("EnsurePartitions = %v, %v, want the three partitions of March 2031", created, err)
	}
	e.clock.Set(at)
	id := ident("w1", "ada")
	n := domain.Notification{Tenant: id.Tenant, Recipient: id.Recipient, Topic: "t", IdemKey: "k1", Title: "hi", Priority: domain.PriorityInfo}
	plan := domain.DeliveryPlan{InboxVisible: true, Deliveries: []domain.PlannedDelivery{{Channel: "in_app"}}}
	if _, err := serving.PersistAndEnqueue(ctx, nil, id, n, plan); err != nil {
		t.Fatalf("a notification in a new month, as the application role = %v, want it written", err)
	}
	for _, table := range []string{"notifications_2031m03", "notification_deliveries_2031m03", "dead_letters_2031m03"} {
		var may bool
		if err := e.db.Admin.QueryRow(ctx, `SELECT has_table_privilege('notify_app', $1, 'SELECT, INSERT, UPDATE, DELETE')`, table).Scan(&may); err != nil || !may {
			t.Errorf("%s: the application role may read and write it = %v, %v, want true", table, may, err)
		}
	}
	e.clock.Set(time.Date(2031, 6, 1, 0, 0, 0, 0, time.UTC))
	retired, err := serving.RetirePartitions(ctx, domain.TableNotifications, time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC))
	if err != nil || len(retired) == 0 {
		t.Errorf("RetirePartitions = %v, %v, want the aged month dropped as the owner", retired, err)
	}
}
