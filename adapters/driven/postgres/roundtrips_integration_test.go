//go:build integration

package postgres

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/truongpx396/intel-notification/domain"
)

// trips counts what a pool sends that waits for an answer: each statement run alone and each batch.
// Preparing a statement the first time is not counted, since it happens once and not per row.
type trips struct{ n atomic.Int64 }

func (t *trips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	t.n.Add(1)
	return ctx
}
func (*trips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (t *trips) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	t.n.Add(1)
	return ctx
}
func (*trips) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (*trips) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

// traced is a pool like e's owner's that counts its round trips.
func (e *env) traced() (*pgxpool.Pool, *trips) {
	e.t.Helper()
	cfg := e.db.Owner.Config()
	count := &trips{}
	cfg.ConnConfig.Tracer = count
	pool, err := pgxpool.NewWithConfig(e.t.Context(), cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(pool.Close)
	return pool, count
}

// R-15: a page costs a few round trips whatever it holds, and not several for every recipient.
func TestABroadcastPageCostsAFewRoundTripsWhateverItHolds(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.createBroadcast(selector("launch", "everyone"))
	job := e.leaseBroadcast()
	pool, count := e.traced()
	s := New(pool, WithClock(e.clock), WithNotify())

	page := pageOf("launch", "u0", "u1", "u2", "u3", "u4", "u5", "u6", "u7", "u8", "u9",
		"u10", "u11", "u12", "u13", "u14", "u15", "u16", "u17", "u18", "u19")
	if err := s.CommitBroadcastPage(t.Context(), *job, page, "c20", false); err != nil {
		t.Fatalf("CommitBroadcastPage: %v", err)
	}
	if n, g, q := e.written(); n != 20 || g != 20 || q != 20 {
		t.Fatalf("wrote %d notifications, %d guards and %d queue rows, want 20 of each", n, g, q)
	}
	if got := count.n.Load(); got > 8 {
		t.Fatalf("a page of 20 took %d round trips, want at most 8 whatever it holds", got)
	}
}

// R-15: reading the preferences and schedules of a page costs a few round trips, not two per recipient.
func TestReadingAPagesPreferencesCostsAFewRoundTrips(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	pool, count := e.traced()
	p := NewPreferences(pool)
	var ids []domain.Identity
	for i := range 20 {
		ids = append(ids, domain.Identity{Realm: "aisat", Tenant: bTenant, Recipient: domain.Recipient{Kind: "user", ID: fmt.Sprintf("u%d", i)}})
	}
	resolved, err := p.ResolveMany(t.Context(), ids, bTopic, domain.TopicDef{DefaultChannels: []domain.ChannelKind{"email"}})
	if err != nil || len(resolved) != 20 {
		t.Fatalf("ResolveMany = %d answers, %v, want 20", len(resolved), err)
	}
	schedules, err := p.ScheduleMany(t.Context(), ids)
	if err != nil || len(schedules) != 20 {
		t.Fatalf("ScheduleMany = %d answers, %v, want 20", len(schedules), err)
	}
	if got := count.n.Load(); got > 10 {
		t.Fatalf("two reads of 20 recipients took %d round trips, want at most 10", got)
	}
}

// R-19: a render within the template TTL asks the database nothing, and an activation through the same store is
// seen by the next render; one made by another process is seen once the TTL passes.
func TestTheRendererKeepsTheActiveVersionForItsTTL(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const realm = domain.Realm("aisat")
	version := func(store *Templates, body string) {
		t.Helper()
		tpl, err := store.PutTemplate(t.Context(), realm, domain.Template{Ref: "r", Channel: "email", Locale: "en", Body: body})
		if err == nil {
			_, err = store.ActivateTemplate(t.Context(), realm, domain.TemplateVersion{Ref: "r", Channel: "email", Locale: "en", Version: tpl.Version})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	other := NewTemplates(e.db.Owner)
	version(other, "first {{ .n }}")
	pool, count := e.traced()
	templates := NewTemplates(pool, WithClock(e.clock), WithTemplateTTL(10*time.Second))
	render := func(want string) {
		t.Helper()
		got, err := templates.Render(t.Context(), domain.RenderRequest{Realm: realm, Topic: "r", Channel: "email", Locale: "en", BodyFormat: domain.FormatHTML, Data: map[string]any{"n": 1}})
		if err != nil || got.Body != want {
			t.Fatalf("Render = %q, %v, want %q", got.Body, err, want)
		}
	}
	render("first 1")
	asked := count.n.Load()
	render("first 1")
	render("first 1")
	if got := count.n.Load() - asked; got != 0 {
		t.Fatalf("two renders within the TTL took %d round trips, want none", got)
	}
	version(templates, "second {{ .n }}")
	render("second 1")
	version(other, "third {{ .n }}")
	render("second 1")
	e.clock.Advance(10 * time.Second)
	render("third 1")
}

// Without a TTL the renderer asks every time, so what another process activates is seen at once.
func TestTheRendererWithoutATTLSeesAnActivationAtOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const realm = domain.Realm("aisat")
	templates, other := NewTemplates(e.db.Owner), NewTemplates(e.db.Owner)
	for i, body := range []string{"first", "second"} {
		tpl, err := other.PutTemplate(t.Context(), realm, domain.Template{Ref: "r", Channel: "email", Locale: "en", Body: body})
		if err == nil {
			_, err = other.ActivateTemplate(t.Context(), realm, domain.TemplateVersion{Ref: "r", Channel: "email", Locale: "en", Version: tpl.Version})
		}
		if err != nil {
			t.Fatal(err)
		}
		got, err := templates.Render(t.Context(), domain.RenderRequest{Realm: realm, Topic: "r", Channel: "email", Locale: "en"})
		if err != nil || got.Body != body {
			t.Fatalf("render %d = %q, %v, want %q", i, got.Body, err, body)
		}
	}
}

// R-19: a parsed template is used only for the text it was parsed from. A version number can come back with
// other text, when rows are removed by hand and saved again.
func TestAParsedTemplateIsNotUsedForOtherText(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	templates := NewTemplates(e.db.Owner)
	for _, body := range []string{"first", "second"} {
		if _, err := e.db.Admin.Exec(t.Context(), `DELETE FROM notification_templates`); err != nil {
			t.Fatal(err)
		}
		tpl, err := templates.PutTemplate(t.Context(), "aisat", domain.Template{Ref: "r", Channel: "email", Locale: "en", Body: body})
		if err == nil {
			_, err = templates.ActivateTemplate(t.Context(), "aisat", domain.TemplateVersion{Ref: "r", Channel: "email", Locale: "en", Version: tpl.Version})
		}
		if err != nil || tpl.Version != 1 {
			t.Fatalf("version %d, %v, want 1", tpl.Version, err)
		}
		got, err := templates.Render(t.Context(), domain.RenderRequest{Realm: "aisat", Topic: "r", Channel: "email", Locale: "en"})
		if err != nil || got.Body != body {
			t.Fatalf("Render = %q, %v, want %q", got.Body, err, body)
		}
	}
}
