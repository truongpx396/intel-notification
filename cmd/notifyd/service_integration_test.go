//go:build integration

package main

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	natscontainer "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/truongpx396/intel-notification/adapters/driving/grpcclient"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
	"github.com/truongpx396/intel-notification/internal/pgtest"
	"github.com/truongpx396/intel-notification/internal/redistest"
	"github.com/truongpx396/intel-notification/migrations"
)

// T049a, T051, NS-011. The service as a process: Build against a real PostgreSQL as its table owner and a
// real Redis, real listeners, and a producer that knows nothing of this repository but the service's API,
// authenticated by a token its host signed, doing what NS-011 says: register a topic and a template, store
// a recipient's addresses, send one notification, and see it delivered on two channels.

func TestMain(m *testing.M) { os.Exit(notifytest.Main(m, notifytest.WithRedis())) }

// mailbox is the email provider: a fake Resend that keeps what it was asked to send.
type mailbox struct {
	srv  *httptest.Server
	mu   sync.Mutex
	sent []map[string]any
	hdr  []http.Header
}

func newMailbox(t *testing.T) *mailbox {
	t.Helper()
	m := &mailbox{}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var msg map[string]any
		_ = json.Unmarshal(body, &msg)
		m.mu.Lock()
		m.sent, m.hdr = append(m.sent, msg), append(m.hdr, r.Header.Clone())
		n := len(m.sent)
		m.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"id": fmt.Sprintf("re_%d", n)})
	}))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mailbox) messages() []map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]map[string]any(nil), m.sent...)
}

// dsnOf is a connection string for the role and database a pool actually uses. Config().ConnString() is
// the string the pool was parsed from, which for a pool the kit copied from the superuser's is not it.
func dsnOf(pool *pgxpool.Pool) string {
	cc := pool.Config().ConnConfig
	u := url.URL{Scheme: "postgres", User: url.UserPassword(cc.User, cc.Password), Host: net.JoinHostPort(cc.Host, strconv.Itoa(int(cc.Port))), Path: cc.Database, RawQuery: "sslmode=disable"}
	return u.String()
}

type bearer string

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}
func (bearer) RequireTransportSecurity() bool { return false }

// world is a running service and the things around it: the host that signs tokens, the mailbox, and the
// producer's connection.
type world struct {
	t       *testing.T
	svc     *Service
	done    chan error
	stop    context.CancelFunc
	db      *pgtest.DB
	mail    *mailbox
	signer  *notifytest.TokenSigner
	conn    *grpc.ClientConn
	catalog *grpcclient.Catalog
	sender  *grpcclient.Client
}

const emailKey = "re_live_the-providers-api-key"

// startService starts a service for one test. withEmail seeds the provider row that makes the email channel
// exist; without it the service has the in-app channel alone.
func startService(t *testing.T, withEmail bool) *world {
	t.Helper()
	return startServiceWith(t, serviceOpts{email: withEmail})
}

func startServiceOf(t *testing.T, withEmail, secondRealm bool) *world {
	t.Helper()
	return startServiceWith(t, serviceOpts{email: withEmail, secondRealm: secondRealm})
}

// serviceOpts says what a test's service is started with: the email provider's row, a second realm "other"
// with a producer bound to it, and a JetStream to ingest from.
type serviceOpts struct {
	email, secondRealm bool
	natsURL            string
	// natsReplicas is NOTIFY_INGEST_REPLICAS; empty is the default of one.
	natsReplicas string
	// webhookSecret and otherWebhookSecret are what Resend signs realm "local"'s and realm "other"'s webhooks
	// with; empty serves no webhook for that realm.
	webhookSecret, otherWebhookSecret string
	// previousWebhookSecret is the secret realm "local" is rotating away from: still accepted, beside the new one.
	previousWebhookSecret string
	// logTo takes the service's log; nil: it is discarded.
	logTo io.Writer
	// redisVia turns Redis' address into the one the service is given, to stand something in between.
	redisVia func(addr string) string
	// twoRoles serves as the application role and gives the owner's address for what needs an owner (D65).
	twoRoles bool
	// before changes the test's database before the service is built on it.
	before func(*pgtest.DB)
	// unstarted builds the service and leaves Run to the test.
	unstarted bool
	adminUI   bool
}

func startServiceWith(t *testing.T, o serviceOpts) *world {
	t.Helper()
	withEmail, secondRealm := o.email, o.secondRealm
	w := &world{t: t, db: pgtest.New(t), mail: newMailbox(t), signer: notifytest.NewTokenSigner("host-key-1")}
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return "file:" + path
	}
	jwks := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		_, _ = rw.Write(notifytest.JWKS(w.signer))
	}))
	t.Cleanup(jwks.Close)

	if withEmail {
		if _, err := w.db.Admin.Exec(t.Context(), `
INSERT INTO channel_providers (realm, channel, provider, priority, config, secret_ref)
VALUES ('local', 'email', 'resend', 0, $1::jsonb, $2)`,
			fmt.Sprintf(`{"from":"Notify <notify@example.test>","base_url":%q}`, w.mail.srv.URL), write("resend-key", emailKey)); err != nil {
			t.Fatal(err)
		}
	}
	redisOpt := redistest.New(t).Client.Options()
	redisAddr := redisOpt.Addr
	if o.redisVia != nil {
		redisAddr = o.redisVia(redisAddr)
	}
	bindings, jwksSetting, operatorTokens := "local-producer=local", "local="+jwks.URL, write("operator", "operator-secret")
	if secondRealm {
		bindings, jwksSetting = "local-producer=local,other-producer=other", "local="+jwks.URL+",other="+jwks.URL
		operatorTokens = "local=" + write("operator", "operator-secret") + ",other=" + write("operator-other", "other-operator-secret")
	}
	var webhookSecrets []string
	if o.webhookSecret != "" {
		webhookSecrets = append(webhookSecrets, "local="+write("resend-webhook-secret", o.webhookSecret))
	}
	if o.previousWebhookSecret != "" {
		webhookSecrets = append(webhookSecrets, "local="+write("resend-webhook-secret-previous", o.previousWebhookSecret))
	}
	if o.otherWebhookSecret != "" {
		webhookSecrets = append(webhookSecrets, "other="+write("resend-webhook-secret-other", o.otherWebhookSecret))
	}
	if o.before != nil {
		o.before(w.db)
	}
	serving, owning := dsnOf(w.db.Owner), ""
	if o.twoRoles {
		serving, owning = dsnOf(w.db.App), dsnOf(w.db.Owner)
	}
	cfg, err := LoadConfig(func(k string) string {
		return map[string]string{
			"NOTIFY_RESEND_WEBHOOK_SECRETS": strings.Join(webhookSecrets, ","),
			"NOTIFY_PG_DSN":                 serving,
			"NOTIFY_PG_OWNER_DSN":           owning,
			"NOTIFY_REDIS_URL":              fmt.Sprintf("redis://%s/%d", redisAddr, redisOpt.DB),
			"NOTIFY_REALM_BINDINGS":         bindings,
			"NOTIFY_RECIPIENT_JWKS":         jwksSetting,
			"NOTIFY_ALLOW_INSECURE_HTTP":    "true",
			"NOTIFY_HTTP_ADDR":              "127.0.0.1:0",
			"NOTIFY_GRPC_ADDR":              "127.0.0.1:0",
			"NOTIFY_METRICS_ADDR":           "127.0.0.1:0",
			"NOTIFY_PUBLIC_URL":             "http://notify.example.test",
			"NOTIFY_UNSUBSCRIBE_KEYS":       "k1=" + write("unsub-key", strings.Repeat("u", 40)),
			"NOTIFY_OPERATOR_TOKENS":        operatorTokens,
			"NOTIFY_ADMIN_UI":               strconv.FormatBool(o.adminUI),
			"NOTIFY_POLL_INTERVAL":          "50ms",
			"NOTIFY_INGEST_NATS_URL":        o.natsURL,
			"NOTIFY_INGEST_REPLICAS":        o.natsReplicas,
		}[k]
	})
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	logTo := o.logTo
	if logTo == nil {
		logTo = io.Discard
	}
	log := slog.New(slog.NewJSONHandler(logTo, nil))
	w.svc, err = Build(t.Context(), cfg, log)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if o.unstarted {
		t.Cleanup(w.svc.Close)
		return w
	}
	ctx, stop := context.WithCancel(context.Background())
	w.stop, w.done = stop, make(chan error, 1)
	go func() { w.done <- w.svc.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-w.done:
			if err != nil {
				t.Errorf("the service stopped with %v, want a clean stop", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("the service did not stop")
		}
		w.svc.Close()
	})

	token := w.signer.Producer("local", "local-producer", time.Now(), 30*time.Minute)
	w.conn, err = grpc.NewClient(w.svc.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(bearer(token)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.conn.Close() })
	w.catalog, w.sender = grpcclient.NewCatalog(w.conn), grpcclient.New(w.conn)
	return w
}

var (
	wsTenant = domain.Tenant{Kind: "workspace", ID: "w1"}
	ada      = domain.Recipient{Kind: "user", ID: "ada"}
)

// final is an error that ends a poll at once: what it reports will not change by waiting.
type final struct{ error }

// eventually polls until check holds or the deadline passes: delivery is asynchronous.
func eventually(deadline time.Duration, check func() error) error {
	end := time.Now().Add(deadline)
	for {
		err := check()
		var f final
		if err == nil || errors.As(err, &f) || time.Now().After(end) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// scenario is NS-011, one step after another, through the service's API only. It returns the name of the
// step that failed and why, or "" when the notification reached both channels.
func (w *world) scenario(skipTemplates bool) (failedAt string, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	step := func(name string, f func() error) bool {
		if err = f(); err != nil {
			failedAt = name
			return false
		}
		return true
	}
	topicDef := domain.TopicDef{DefaultChannels: []domain.ChannelKind{"in_app", "email"}, DefaultPriority: domain.PriorityInfo}
	putTemplate := func(ch domain.ChannelKind, subject, body string) error {
		stored, err := w.catalog.PutTemplate(ctx, domain.Template{Ref: "invoice_overdue", Channel: ch, Locale: "en", Subject: subject, Body: body})
		if err != nil {
			return err
		}
		_, err = w.catalog.ActivateTemplate(ctx, domain.TemplateVersion{Ref: "invoice_overdue", Channel: ch, Locale: "en", Version: stored.Version})
		return err
	}
	var receipt domain.Receipt
	ok := step("register the topic", func() error {
		_, err := w.catalog.UpsertTopic(ctx, "invoice_overdue", topicDef)
		return err
	}) && (skipTemplates || step("register the email template", func() error {
		return putTemplate("email", "Invoice {{ .number }} is overdue", "Hello {{ .name }}, invoice {{ .number }} is overdue.")
	})) && (skipTemplates || step("register the in-app template", func() error {
		return putTemplate("in_app", "Invoice {{ .number }} is overdue", "{{ .name }}, please pay.")
	})) && step("store the recipient's addresses", func() error {
		got, err := w.catalog.PutAddresses(ctx, wsTenant, ada, "email", []domain.Address{{Value: "ada@example.test", Locale: "en"}})
		if err == nil && len(got) != 1 {
			err = fmt.Errorf("the service stored %d addresses, want 1", len(got))
		}
		return err
	}) && step("send one notification", func() error {
		var err error
		receipt, err = w.sender.Notify(ctx, domain.Notification{
			Tenant: wsTenant, Recipient: ada, Topic: "invoice_overdue", IdemKey: "invoice:42:overdue",
			Data: map[string]any{"number": "INV-42", "name": "Ada"},
		})
		if err == nil && !receipt.Applied {
			err = errors.New("the notification was not applied")
		}
		return err
	}) && step("see it delivered on two channels", func() error {
		return eventually(20*time.Second, func() error {
			st, err := w.sender.Status(ctx, domain.StatusRequest{Tenant: wsTenant, Recipient: ada, IdemKey: "invoice:42:overdue"})
			if err != nil {
				return err
			}
			states := map[domain.ChannelKind]string{}
			for _, d := range st.Deliveries {
				states[d.Channel] = d.State
			}
			if states["in_app"] != "delivered" || states["email"] != "delivered" {
				err := fmt.Errorf("deliveries are %v, want in_app and email delivered", states)
				for _, state := range states {
					// A delivery that ended in anything but delivered has ended: waiting will not change it.
					if state != "delivered" && state != "pending" && state != "" {
						return final{err}
					}
				}
				return err
			}
			return nil
		})
	})
	_ = ok
	return failedAt, err
}

func TestNS011AProducerThatKnowsOnlyTheAPIGetsOneNotificationDeliveredOnTwoChannels(t *testing.T) {
	t.Parallel()
	w := startService(t, true)
	if failedAt, err := w.scenario(false); err != nil {
		t.Fatalf("the scenario failed at %q: %v", failedAt, err)
	}

	// What was delivered, read from where it landed and not from what the service says of itself.
	msgs := w.mail.messages()
	if len(msgs) != 1 {
		t.Fatalf("the provider was asked to send %d messages, want 1", len(msgs))
	}
	if msgs[0]["subject"] != "Invoice INV-42 is overdue" || fmt.Sprint(msgs[0]["to"]) != "[ada@example.test]" {
		t.Fatalf("the message = %v, want the template rendered from the notification's data, to the address stored through the API", msgs[0])
	}
	if html, _ := msgs[0]["html"].(string); !strings.Contains(html, "Hello Ada, invoice INV-42 is overdue.") || !strings.Contains(html, "Unsubscribe") {
		t.Fatalf("the body = %q, want the rendered copy and the unsubscribe footer a non-essential topic carries", html)
	}
	if h, _ := msgs[0]["headers"].(map[string]any); h["List-Unsubscribe-Post"] != "List-Unsubscribe=One-Click" {
		t.Fatalf("headers = %v, want RFC 8058's one-click headers", h)
	}

	// And in the recipient's inbox, over the REST surface, with a token their host signed.
	req, _ := http.NewRequest(http.MethodGet, "http://"+w.svc.HTTPAddr()+"/notifications", nil)
	req.Header.Set("Authorization", "Bearer "+w.signer.Recipient("local", wsTenant, ada, time.Now(), 10*time.Minute))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var list struct {
		Items []struct {
			Topic, Title string
		} `json:"items"`
	}
	body, _ := io.ReadAll(resp.Body)
	if err := json.Unmarshal(body, &list); err != nil || resp.StatusCode != 200 || len(list.Items) != 1 || list.Items[0].Topic != "invoice_overdue" || list.Items[0].Title != "Invoice INV-42 is overdue" {
		t.Fatalf("the inbox = %d %s, want the one notification, its title rendered from the in-app template", resp.StatusCode, body)
	}

	// Another recipient's token opens another inbox, and no token opens none.
	for name, header := range map[string]string{
		"another recipient": "Bearer " + w.signer.Recipient("local", wsTenant, domain.Recipient{Kind: "user", ID: "grace"}, time.Now(), time.Minute),
		"no token":          "",
	} {
		req, _ := http.NewRequest(http.MethodGet, "http://"+w.svc.HTTPAddr()+"/notifications", nil)
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if name == "no token" && r.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401", name, r.StatusCode)
		}
		if name == "another recipient" && (r.StatusCode != 200 || strings.Contains(string(b), "invoice_overdue")) {
			t.Errorf("%s: %d %s, want an empty inbox that is not Ada's", name, r.StatusCode, b)
		}
	}
	if r, err := http.Get("http://" + w.svc.HTTPAddr() + "/readyz"); err != nil || r.StatusCode != 200 {
		t.Errorf("readyz = %v, %v, want 200", r, err)
	}

	// The operator's route: erasure takes the operator's token, in the realm it administers, and nothing else.
	erase := func(auth string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, "http://"+w.svc.HTTPAddr()+"/admin/erasure",
			strings.NewReader(`{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"ada"}}`))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		b, _ := io.ReadAll(r.Body)
		return r.StatusCode, string(b)
	}
	if code, _ := erase("Bearer " + w.signer.Recipient("local", wsTenant, ada, time.Now(), time.Minute)); code != http.StatusUnauthorized {
		t.Errorf("erasure with a recipient's token: %d, want 401: a recipient token is not an operator credential", code)
	}
	if code, _ := erase(""); code != http.StatusUnauthorized {
		t.Errorf("erasure with no credential: %d, want 401", code)
	}
	if code, body := erase("Bearer operator-secret"); code != http.StatusOK || !strings.Contains(body, "notifications") {
		t.Errorf("erasure with the operator's token: %d %s, want 200 and the rows removed per table", code, body)
	}
}

// operatorGet asks the running service a read as the operator of realm local, and decodes its 200.
func (w *world) operatorGet(path string, into any) {
	w.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, "http://"+w.svc.HTTPAddr()+path, nil)
	req.Header.Set("Authorization", "Bearer operator-secret")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		w.t.Fatal(err)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusOK {
		w.t.Fatalf("GET %s = %d %s, want 200", path, r.StatusCode, b)
	}
	if err := json.Unmarshal(b, into); err != nil {
		w.t.Fatalf("GET %s: %v in %s", path, err, b)
	}
}

// T044b through the service: what an operator reads of one notification that was really delivered.
func TestAnOperatorReadsWhatTheServiceDid(t *testing.T) {
	t.Parallel()
	w := startService(t, true)
	if failedAt, err := w.scenario(false); err != nil {
		t.Fatalf("the scenario failed at %q: %v", failedAt, err)
	}

	var history struct {
		Items []struct {
			Topic      string `json:"topic"`
			IdemKey    string `json:"idem_key"`
			Deliveries []struct{ Channel, State string }
		} `json:"items"`
	}
	w.operatorGet("/admin/recipients/notifications?tenant_kind=workspace&tenant_id=w1&recipient_kind=user&recipient_id=ada", &history)
	if len(history.Items) != 1 || history.Items[0].IdemKey != "invoice:42:overdue" || len(history.Items[0].Deliveries) != 2 {
		t.Errorf("history %+v, want the notification with its two deliveries", history.Items)
	}
	var deliveries struct {
		Items []struct{ Channel, Outcome string }
	}
	w.operatorGet("/admin/notifications/deliveries?tenant_kind=workspace&tenant_id=w1", &deliveries)
	if len(deliveries.Items) != 2 || deliveries.Items[0].Outcome != "delivered" || deliveries.Items[1].Outcome != "delivered" {
		t.Errorf("deliveries %+v, want both delivered", deliveries.Items)
	}
	var catalog struct {
		Realm    string
		Channels []string
		Topics   []struct{ Topic string }
	}
	w.operatorGet("/admin/catalog", &catalog)
	if catalog.Realm != "local" || !slices.Contains(catalog.Channels, "email") || len(catalog.Topics) != 1 || catalog.Topics[0].Topic != "invoice_overdue" {
		t.Errorf("catalog %+v, want realm local, its topic and its channels", catalog)
	}
	var dead struct{ Items []any }
	w.operatorGet("/admin/notifications/dead-letters", &dead)
	if dead.Items == nil || len(dead.Items) != 0 {
		t.Errorf("dead letters %+v, want an empty list", dead.Items)
	}
	var defaults struct {
		Preferences []struct{ Topic, Channel string }
	}
	w.operatorGet("/admin/tenants/workspace/w1/preferences", &defaults)
	if defaults.Preferences == nil || len(defaults.Preferences) != 0 {
		t.Errorf("defaults %+v, want none set", defaults.Preferences)
	}
}

// T044c through the service: the admin page is there when the service is told to serve it, and not before.
func TestTheServiceServesTheAdminPageOnlyWhenAskedTo(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		on   bool
		want int
	}{{true, http.StatusOK}, {false, http.StatusNotFound}} {
		t.Run(strconv.FormatBool(tc.on), func(t *testing.T) {
			t.Parallel()
			w := startServiceWith(t, serviceOpts{adminUI: tc.on})
			r, err := http.Get("http://" + w.svc.HTTPAddr() + "/admin/ui/")
			if err != nil {
				t.Fatal(err)
			}
			defer r.Body.Close()
			if r.StatusCode != tc.want {
				t.Errorf("GET /admin/ui/ = %d, want %d", r.StatusCode, tc.want)
			}
		})
	}
}

// T051's "show it can fail", the first half: a service with one channel only. The scenario fails at the step
// that needs the second channel, and says what is missing.
func TestTheScenarioFailsWhenTheServiceHasOneChannelOnly(t *testing.T) {
	t.Parallel()
	w := startService(t, false)
	failedAt, err := w.scenario(false)
	if failedAt != "register the topic" || !errors.Is(err, domain.ErrUnknownChannel) || !strings.Contains(err.Error(), "email") {
		t.Fatalf("the scenario failed at %q with %v, want the topic naming email refused as an unregistered channel", failedAt, err)
	}
}

// ...and the second: the template registration is skipped. Everything is accepted, and the notification
// reaches the provider as nothing, because there is no copy to send: it is rejected, and the scenario fails
// at the delivery it was written to see.
func TestTheScenarioFailsWhenTheTemplateRegistrationIsSkipped(t *testing.T) {
	t.Parallel()
	w := startService(t, true)
	failedAt, err := w.scenario(true)
	if failedAt != "see it delivered on two channels" || err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("the scenario failed at %q with %v, want it to fail at the delivery, the email rejected for want of copy", failedAt, err)
	}
	if n := len(w.mail.messages()); n != 0 {
		t.Fatalf("the provider was asked to send %d messages, want none: there was nothing to say", n)
	}
}

// Isolation is the schema's, so the service refuses a database role that would skip it.
func TestTheServiceRefusesADatabaseRoleThatBypassesRowLevelSecurity(t *testing.T) {
	t.Parallel()
	db := pgtest.New(t)
	redisOpt := redistest.New(t).Client.Options()
	env := func(dsn string, allow string) func(string) string {
		return func(k string) string {
			return map[string]string{
				"NOTIFY_PG_DSN": dsn, "NOTIFY_REDIS_URL": fmt.Sprintf("redis://%s/%d", redisOpt.Addr, redisOpt.DB),
				"NOTIFY_REALM_BINDINGS": "p=local", "NOTIFY_RECIPIENT_JWKS": "local=https://host.example.test/jwks.json",
				"NOTIFY_HTTP_ADDR": "127.0.0.1:0", "NOTIFY_GRPC_ADDR": "127.0.0.1:0", "NOTIFY_METRICS_ADDR": "off", "NOTIFY_ALLOW_PRIVILEGED_DB_ROLE": allow,
			}[k]
		}
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg, err := LoadConfig(env(dsnOf(db.Admin), ""))
	if err != nil {
		t.Fatal(err)
	}
	if svc, err := Build(t.Context(), cfg, log); err == nil || !strings.Contains(err.Error(), "row-level security") {
		if svc != nil {
			svc.Close()
		}
		t.Fatalf("Build as a superuser = %v, want a refusal naming row-level security", err)
	}
	cfg, err = LoadConfig(env(dsnOf(db.Admin), "true"))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := Build(t.Context(), cfg, log)
	if err != nil {
		t.Fatalf("Build with the override = %v, want it to start (a throwaway development database)", err)
	}
	svc.Close()
}

// producerAs is a producer's clients, authenticated as principal of realm.
func (w *world) producerAs(realm domain.Realm, principal string) (*grpcclient.Catalog, *grpcclient.Client) {
	w.t.Helper()
	token := w.signer.Producer(realm, principal, time.Now(), 30*time.Minute)
	conn, err := grpc.NewClient(w.svc.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(bearer(token)))
	if err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() { _ = conn.Close() })
	return grpcclient.NewCatalog(conn), grpcclient.New(conn)
}

// NR-009, D31. One process, two realms: each producer registers and sends in the realm it is bound to and
// cannot see the other's. The topic one registers is unknown to the other, and a token one host signed for
// one realm opens nothing in the other.
func TestTwoRealmsInOneProcessNeverMeet(t *testing.T) {
	t.Parallel()
	w := startServiceOf(t, false, true)
	catalogLocal, senderLocal := w.producerAs("local", "local-producer")
	catalogOther, senderOther := w.producerAs("other", "other-producer")
	ctx := context.Background()
	only := domain.TopicDef{DefaultChannels: []domain.ChannelKind{"in_app"}, DefaultPriority: domain.PriorityInfo}
	if _, err := catalogOther.UpsertTopic(ctx, "only_in_other", only); err != nil {
		t.Fatalf("the other realm's producer registering its topic: %v", err)
	}
	note := domain.Notification{Tenant: wsTenant, Recipient: ada, Topic: "only_in_other", IdemKey: "k1", Title: "Hello"}
	if _, err := senderLocal.Notify(ctx, note); !errors.Is(err, domain.ErrUnknownTopic) {
		t.Fatalf("local's producer sending on a topic only the other realm registered = %v, want ErrUnknownTopic: a realm's topics are its own", err)
	}
	if r, err := senderOther.Notify(ctx, note); err != nil || !r.Applied {
		t.Fatalf("the other realm's producer sending its own topic = %+v, %v, want it applied", r, err)
	}
	// Local registers the same name with different defaults: neither disturbs the other.
	if _, err := catalogLocal.UpsertTopic(ctx, "only_in_other", domain.TopicDef{DefaultChannels: []domain.ChannelKind{"in_app"}, DefaultPriority: domain.PriorityCritical, Essential: true}); err != nil {
		t.Fatalf("local registering the same topic name: %v", err)
	}
	var local, other struct{ prio, realm string }
	if err := w.db.Admin.QueryRow(ctx, `SELECT default_priority, realm FROM notification_topics WHERE realm = 'local' AND topic = 'only_in_other'`).Scan(&local.prio, &local.realm); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Admin.QueryRow(ctx, `SELECT default_priority, realm FROM notification_topics WHERE realm = 'other' AND topic = 'only_in_other'`).Scan(&other.prio, &other.realm); err != nil {
		t.Fatal(err)
	}
	if local.prio != "critical" || other.prio != "info" {
		t.Fatalf("the topics hold priorities %q (local) and %q (other), want critical and info: each realm registered its own", local.prio, other.prio)
	}
	// The notification was stored in the realm that sent it.
	var inOther, inLocal int
	_ = w.db.Admin.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE realm = 'other'`).Scan(&inOther)
	_ = w.db.Admin.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE realm = 'local'`).Scan(&inLocal)
	if inOther != 1 || inLocal != 0 {
		t.Fatalf("notifications stored: %d in other, %d in local, want 1 and 0", inOther, inLocal)
	}
	// A producer's token for one realm, naming the other's principal, opens nothing.
	forged := w.signer.Producer("local", "other-producer", time.Now(), time.Minute)
	conn, err := grpc.NewClient(w.svc.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(bearer(forged)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := grpcclient.New(conn).Notify(ctx, note); err == nil {
		t.Fatal("a token claiming realm local with the other realm's principal was accepted: a principal is the realm it is bound to, and its token must say so")
	}
	// An operator administers the realm of their token: local's cannot erase in other's.
	erase := func(token string) int {
		req, _ := http.NewRequest(http.MethodPost, "http://"+w.svc.HTTPAddr()+"/admin/erasure", strings.NewReader(`{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"ada"}}`))
		req.Header.Set("Authorization", "Bearer "+token)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		return r.StatusCode
	}
	if code := erase("operator-secret"); code != http.StatusOK {
		t.Fatalf("local's operator erasing: %d", code)
	}
	var left int
	_ = w.db.Admin.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE realm = 'other'`).Scan(&left)
	if left != 1 {
		t.Fatalf("%d notifications left in realm other after local's operator erased: an operator's erasure is in the realm of their token (NR-009)", left)
	}
	if code := erase("other-operator-secret"); code != http.StatusOK {
		t.Fatalf("other's operator erasing: %d", code)
	}
	_ = w.db.Admin.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE realm = 'other'`).Scan(&left)
	if left != 0 {
		t.Fatalf("%d notifications left in realm other after its own operator erased the recipient", left)
	}
}

// T052, D23. A producer that publishes instead of calling: a message on the realm's subject becomes a
// notification in that realm, acknowledged after the commit, with the service as the only thing between the
// bus and the database.
func TestTheServiceIngestsFromJetStreamInTheRealmOfTheSubject(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	ctr, err := natscontainer.Run(ctx, "nats:2.11-alpine")
	if err != nil {
		t.Fatalf("start NATS: %v", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	url, err := ctr.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w := startServiceWith(t, serviceOpts{natsURL: url})
	if _, err := w.catalog.UpsertTopic(ctx, "invoice_overdue", domain.TopicDef{DefaultChannels: []domain.ChannelKind{"in_app"}, DefaultPriority: domain.PriorityInfo}); err != nil {
		t.Fatal(err)
	}

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	subject := "notify.ingest.local." + domain.TenantToken(wsTenant)
	publish := func(body string) {
		t.Helper()
		if _, err := js.Publish(ctx, subject, []byte(body)); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	// The body names another realm, which is not read; and the same key twice, which is one notification.
	good := `{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"ada"},"topic":"invoice_overdue","idem_key":"invoice:42:overdue","title":"Overdue","realm":"other"}`
	publish(good)
	publish(good)
	publish(`{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"ada"},"topic":"invoice_overdue"}`) // no idem_key: poison

	err = eventually(30*time.Second, func() error {
		var notified, parked int
		_ = w.db.Admin.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE realm = 'local'`).Scan(&notified)
		_ = w.db.Admin.QueryRow(ctx, `SELECT count(*) FROM dead_letters WHERE source = 'bus' AND realm = 'local'`).Scan(&parked)
		if notified != 1 || parked != 1 {
			return fmt.Errorf("%d notifications and %d parked, want 1 and 1", notified, parked)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The dead-letter copy is in a stream of its own, and the ingest stream holds only what was published.
	for name, want := range map[string]uint64{"NOTIFY_INGEST": 3, "NOTIFY_DLQ": 1} {
		err = eventually(10*time.Second, func() error {
			s, err := js.Stream(ctx, name)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			info, err := s.Info(ctx)
			if err != nil {
				return err
			}
			if info.State.Msgs != want {
				return fmt.Errorf("%s holds %d messages, want %d", name, info.State.Msgs, want)
			}
			return nil
		})
		if err != nil {
			t.Error(err)
		}
	}
}

// T044a, NR-032, D14. The Resend webhook through the service, over real sockets: the route exists only when
// the realm has a secret, a callback is verified before it is read, and one that verifies applies what it says
// in the realm of the endpoint, which is the provider's own configuration and not the callback's.

const webhookSecret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"

// svixHeaders is what Resend's sender puts on a callback: the Svix id, timestamp and signature over the body.
func svixHeaders(secret, id string, at time.Time, body string) http.Header {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil {
		panic(err)
	}
	mac := hmac.New(sha256.New, key)
	fmt.Fprintf(mac, "%s.%d.%s", id, at.Unix(), body)
	h := http.Header{}
	h.Set("Svix-Id", id)
	h.Set("Svix-Timestamp", strconv.FormatInt(at.Unix(), 10))
	h.Set("Svix-Signature", "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return h
}

// callback posts body to the service's Resend webhook with header, and returns the status code.
func (w *world) callback(body string, header http.Header) int {
	w.t.Helper()
	return w.callbackAt("/webhooks/email/resend", body, header)
}

func (w *world) callbackAt(path, body string, header http.Header) int {
	w.t.Helper()
	req, err := http.NewRequestWithContext(w.t.Context(), http.MethodPost, "http://"+w.svc.HTTPAddr()+path, strings.NewReader(body))
	if err != nil {
		w.t.Fatal(err)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		w.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if b, _ := io.ReadAll(resp.Body); len(b) != 0 && resp.StatusCode == http.StatusUnauthorized {
		w.t.Errorf("a refused callback was answered with a body of %d bytes, want none", len(b))
	}
	return resp.StatusCode
}

func TestAResendBounceSuppressesTheAddressOnlyWhenItIsSigned(t *testing.T) {
	t.Parallel()
	w := startServiceWith(t, serviceOpts{email: true, webhookSecret: webhookSecret})
	if failedAt, err := w.scenario(false); err != nil {
		t.Fatalf("the scenario failed at %q: %v", failedAt, err)
	}
	messages := w.mail.messages()
	if len(messages) != 1 {
		t.Fatalf("%d messages reached the provider, want 1", len(messages))
	}
	hash := domain.SuppressionHash("email", "ada@example.test")
	suppressions := func() (reasons []string) {
		rows, err := w.db.Admin.Query(t.Context(), `SELECT reason FROM channel_suppressions WHERE realm = 'local' AND channel = 'email' AND address_hash = $1`, hash)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var r string
			if err := rows.Scan(&r); err != nil {
				t.Fatal(err)
			}
			reasons = append(reasons, r)
		}
		return reasons
	}
	providerStatus := func() string {
		var st *string
		if err := w.db.Admin.QueryRow(t.Context(), `SELECT provider_status FROM notification_deliveries WHERE channel = 'email' AND provider_message_id = 're_1'`).Scan(&st); err != nil {
			t.Fatal(err)
		}
		if st == nil {
			return ""
		}
		return *st
	}
	bounce := `{"type":"email.bounced","data":{"email_id":"re_1","to":["ada@example.test"],"bounce":{"type":"Permanent"}}}`
	now := time.Now()

	// Unsigned, signed with another endpoint's secret, and signed a day ago: each is refused with no body, and
	// nothing is suppressed, because a forged bounce is a denial of notification that looks like operation.
	other := "whsec_" + base64.StdEncoding.EncodeToString([]byte("another endpoint's secret"))
	for name, header := range map[string]http.Header{
		"unsigned":                            nil,
		"another secret":                      svixHeaders(other, "msg_1", now, bounce),
		"a day old":                           svixHeaders(webhookSecret, "msg_1", now.Add(-24*time.Hour), bounce),
		"signed over a body but sent another": svixHeaders(webhookSecret, "msg_1", now, strings.Replace(bounce, "Permanent", "Transient", 1)),
	} {
		if code := w.callback(bounce, header); code != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401", name, code)
		}
	}
	if got := suppressions(); len(got) != 0 || providerStatus() != "" {
		t.Fatalf("after callbacks that did not verify: suppressions %v and status %q, want neither", got, providerStatus())
	}

	// Signed: applied, in realm local's, and a replay of it changes nothing.
	for i := 0; i < 2; i++ {
		if code := w.callback(bounce, svixHeaders(webhookSecret, "msg_2", now, bounce)); code != http.StatusNoContent {
			t.Fatalf("a signed bounce: status %d, want 204 (attempt %d)", code, i+1)
		}
	}
	if got := suppressions(); len(got) != 1 || got[0] != "hard_bounce" {
		t.Fatalf("suppressions = %v, want one hard_bounce for ada's address in realm local", got)
	}
	if got := providerStatus(); got != "bounced" {
		t.Fatalf("the delivery's provider status = %q, want bounced", got)
	}

	// And the next notification to that address is not sent: the suppression is what the dispatcher reads.
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if _, err := w.sender.Notify(ctx, domain.Notification{Tenant: wsTenant, Recipient: ada, Topic: "invoice_overdue", IdemKey: "invoice:43:overdue", Data: map[string]any{"number": "INV-43", "name": "Ada"}}); err != nil {
		t.Fatal(err)
	}
	if err := eventually(20*time.Second, func() error {
		st, err := w.sender.Status(ctx, domain.StatusRequest{Tenant: wsTenant, Recipient: ada, IdemKey: "invoice:43:overdue"})
		if err != nil {
			return err
		}
		for _, d := range st.Deliveries {
			if d.Channel == "email" && d.State == "suppressed" {
				return nil
			}
		}
		return fmt.Errorf("deliveries = %+v, want email suppressed", st.Deliveries)
	}); err != nil {
		t.Fatal(err)
	}
	if n := len(w.mail.messages()); n != 1 {
		t.Fatalf("%d messages reached the provider, want still 1: the bounced address must not be mailed again", n)
	}

	// A signed callback naming a message nobody sent is a 404, so the provider tries again later.
	unknown := `{"type":"email.delivered","data":{"email_id":"re_999","to":["x@example.test"]}}`
	if code := w.callback(unknown, svixHeaders(webhookSecret, "msg_3", now, unknown)); code != http.StatusNotFound {
		t.Fatalf("a delivery callback for an unknown message: status %d, want 404", code)
	}
	// A signed body that makes no sense is the provider's to fix, not a fault.
	garbage := `{"type":"email.bounced","data":"x"}`
	if code := w.callback(garbage, svixHeaders(webhookSecret, "msg_4", now, garbage)); code != http.StatusBadRequest {
		t.Fatalf("a signed body that is not an event: status %d, want 400", code)
	}
}

func TestWithoutAWebhookSecretTheRouteIsNotServed(t *testing.T) {
	t.Parallel()
	w := startService(t, true)
	body := `{"type":"email.bounced","data":{"email_id":"re_1","to":["a@example.test"],"bounce":{"type":"Permanent"}}}`
	if code := w.callback(body, svixHeaders(webhookSecret, "msg_1", time.Now(), body)); code != http.StatusNotFound {
		t.Fatalf("status %d, want 404: a service with no secret to verify with serves no webhook, and does not accept what it cannot check", code)
	}
}

// Two realms in one process each have their own webhook and their own secret, and a callback's suppression is
// written under the realm of the endpoint it arrived at, whatever it says.
func TestEachRealmHasItsOwnResendWebhookAndSuppressesOnlyInItsOwnRealm(t *testing.T) {
	t.Parallel()
	const otherSecret = "whsec_" + "b3RoZXItcmVhbG1zLXdlYmhvb2stc2VjcmV0LTAxMjM0NTY3ODk="
	w := startServiceWith(t, serviceOpts{secondRealm: true, webhookSecret: webhookSecret, otherWebhookSecret: otherSecret})
	body := `{"type":"email.bounced","data":{"email_id":"re_nobody","to":["ada@example.test"],"bounce":{"type":"Permanent"}}}`
	now := time.Now()
	hash := domain.SuppressionHash("email", "ada@example.test")
	suppressedIn := func(realm string) int {
		var n int
		if err := w.db.Admin.QueryRow(t.Context(), `SELECT count(*) FROM channel_suppressions WHERE realm = $1 AND channel = 'email' AND address_hash = $2`, realm, hash).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// With two realms served there is no plain route: which realm would it be?
	if code := w.callback(body, svixHeaders(webhookSecret, "msg_1", now, body)); code != http.StatusNotFound {
		t.Fatalf("the plain route with two realms served: status %d, want 404", code)
	}
	// Another realm's secret opens nothing here.
	if code := w.callbackAt("/webhooks/email/resend-other", body, svixHeaders(webhookSecret, "msg_2", now, body)); code != http.StatusUnauthorized {
		t.Fatalf("realm other's route with realm local's secret: status %d, want 401", code)
	}
	if suppressedIn("local")+suppressedIn("other") != 0 {
		t.Fatal("an address was suppressed by a callback that did not verify")
	}
	// Its own secret does: the message is nobody's yet (404, so the provider retries), but the address is dead,
	// in the realm of the endpoint and in no other.
	if code := w.callbackAt("/webhooks/email/resend-other", body, svixHeaders(otherSecret, "msg_3", now, body)); code != http.StatusNotFound {
		t.Fatalf("realm other's route with its own secret: status %d, want 404 (an unknown delivery, asked to retry)", code)
	}
	if got, other := suppressedIn("local"), suppressedIn("other"); got != 0 || other != 1 {
		t.Fatalf("suppressions in local = %d and in other = %d, want 0 and 1: the realm is the endpoint's", got, other)
	}
	if code := w.callbackAt("/webhooks/email/resend-local", body, svixHeaders(webhookSecret, "msg_4", now, body)); code != http.StatusNotFound {
		t.Fatalf("realm local's route with its own secret: status %d, want 404", code)
	}
	if got, other := suppressedIn("local"), suppressedIn("other"); got != 1 || other != 1 {
		t.Fatalf("suppressions in local = %d and in other = %d, want 1 and 1", got, other)
	}
}

// A secret is rotated by overlap: both the new one and the one being retired verify until the old is dropped.
func TestAResendWebhookSecretIsRotatedByOverlap(t *testing.T) {
	t.Parallel()
	const previous = "whsec_" + "cHJldmlvdXMtc2VjcmV0LWJlaW5nLXJldGlyZWQtMDEyMzQ1Njc="
	w := startServiceWith(t, serviceOpts{webhookSecret: webhookSecret, previousWebhookSecret: previous})
	// A delivery event for a message nobody sent: a 404 means it verified and was read, and a 401 that it did not.
	body := `{"type":"email.delivered","data":{"email_id":"re_none","to":["x@example.test"]}}`
	now := time.Now()
	for name, secret := range map[string]string{"the new secret": webhookSecret, "the secret being retired": previous} {
		if code := w.callback(body, svixHeaders(secret, "msg_1", now, body)); code != http.StatusNotFound {
			t.Errorf("signed with %s: status %d, want 404 (verified)", name, code)
		}
	}
	unknown := "whsec_" + base64.StdEncoding.EncodeToString([]byte("a secret nobody configured"))
	if code := w.callback(body, svixHeaders(unknown, "msg_2", now, body)); code != http.StatusUnauthorized {
		t.Errorf("signed with a secret nobody configured: status %d, want 401", code)
	}
}

// httpGet is one GET without credentials.
func httpGet(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

// R-02. What the engine alarms on reaches a scraper: a delivery parked as a dead letter, and the calls that
// brought it, are in /metrics, on a listener of its own and not on the recipient-facing one.
func TestADeadLetteredDeliveryIsScrapedFromMetrics(t *testing.T) {
	t.Parallel()
	w := startService(t, true)
	// With no templates the email has no copy to send, so it is rejected and parked.
	if failedAt, err := w.scenario(true); err == nil {
		t.Fatalf("the scenario passed (%q), want the email rejected for want of copy", failedAt)
	}
	addr := w.svc.MetricsAddr()
	if addr == "" {
		t.Fatal("no metrics listener")
	}
	var body string
	if err := eventually(20*time.Second, func() error {
		var code int
		code, body = httpGet(t, "http://"+addr+"/metrics")
		if code != http.StatusOK || !strings.Contains(body, `notify_dlq_dead_count_total{channel="email",reason="rejected"} 1`) {
			return fmt.Errorf("/metrics = %d, with no dead letter counted", code)
		}
		return nil
	}); err != nil {
		t.Fatalf("%v", err)
	}
	for _, want := range []string{`notify_grpc_requests_total{code="OK",method="/notify.v1.Notifier/Notify"} 1`, `notify_deliveries_total{channel="email",outcome="rejected"} 1`, "notify_dispatch_claim_duration_seconds_count "} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics has no %q", want)
		}
	}
	if code, _ := httpGet(t, "http://"+w.svc.HTTPAddr()+"/metrics"); code != http.StatusNotFound {
		t.Errorf("GET /metrics on the recipient-facing listener = %d, want 404", code)
	}
}

// R-03. A stop with a live stream open ends the stream at once, lets the call in flight finish, and returns
// well inside the grace; before, the stream held the HTTP shutdown until it gave up and the call was cut.
func TestShutdownEndsStreamsAndLetsACallInFlightFinish(t *testing.T) {
	t.Parallel()
	w := startService(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if _, err := w.catalog.UpsertTopic(ctx, "t", domain.TopicDef{DefaultChannels: []domain.ChannelKind{"in_app"}, DefaultPriority: domain.PriorityInfo}); err != nil {
		t.Fatal(err)
	}

	// A live stream, open.
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+w.svc.HTTPAddr()+"/notifications/stream", nil)
	req.Header.Set("Authorization", "Bearer "+w.signer.Recipient("local", wsTenant, ada, time.Now(), 10*time.Minute))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	stream := bufio.NewReader(resp.Body)
	if line, err := stream.ReadString('\n'); err != nil || !strings.HasPrefix(line, "event: count") {
		t.Fatalf("the stream began %q, %v", line, err)
	}

	// A producer's call, held in flight by a lock on the table it writes.
	lock, err := w.db.Admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := lock.Exec(ctx, `LOCK TABLE notify_idem IN EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() {
		_, err := w.sender.Notify(ctx, domain.Notification{Tenant: wsTenant, Recipient: ada, Topic: "t", IdemKey: "k1", Title: "Hello"})
		sent <- err
	}()
	if err := eventually(10*time.Second, func() error {
		var waiting int
		if err := w.db.Admin.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
			return final{err}
		}
		if waiting == 0 {
			return errors.New("the call is not waiting on the lock yet")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	w.stop()
	unlocked := make(chan error, 1)
	time.AfterFunc(time.Second, func() { unlocked <- lock.Commit(ctx) })
	if err := <-sent; err != nil {
		t.Errorf("the call in flight at the stop failed: %v", err)
	}
	if err := <-unlocked; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-w.done:
		w.done <- err // the cleanup reads it too
	case <-time.After(30 * time.Second):
		t.Fatal("the service did not stop")
	}
	if took := time.Since(start); took > 8*time.Second {
		t.Errorf("the service took %v to stop with a stream open, want it to end the stream and stop", took)
	}
}

// R-07. A load balancer asks grpc.health.v1, with no credentials of a producer, and is told when the
// service is on its way out.
func TestGRPCHealthNeedsNoCredentialsAndTurnsNotServingAtShutdown(t *testing.T) {
	t.Parallel()
	w := startService(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(w.svc.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	health := healthpb.NewHealthClient(conn)

	got, err := health.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || got.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("Check = %v, %v, want SERVING", got, err)
	}
	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	watch, err := health.Watch(watchCtx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if first, err := watch.Recv(); err != nil || first.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("the watch began %v, %v, want SERVING", first, err)
	}
	w.stop()
	if next, err := watch.Recv(); err != nil || next.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("after the stop the watch said %v, %v, want NOT_SERVING", next, err)
	}
	stopWatch() // a watcher that stays would hold the graceful stop to its grace
	select {
	case err := <-w.done:
		w.done <- err // the cleanup reads it too
	case <-time.After(30 * time.Second):
		t.Fatal("the service did not stop")
	}
}

// R-17. A binary and a database that do not agree about the schema do not run together: missing tables and
// policies are not found when a request is, and one that was changed under a recorded version is another
// schema. A database ahead of the binary is refused too, unless the operator says to start anyway, which is
// how a binary is rolled back after a migration.
func TestTheServiceRefusesASchemaThatIsNotItsOwn(t *testing.T) {
	t.Parallel()
	redisOpt := redistest.New(t).Client.Options()
	cases := []struct {
		name, tamper string
		allowNewer   bool
		want         error
	}{
		{"its own", `SELECT 1`, false, nil},
		{"behind", `DELETE FROM notify_schema_migrations WHERE version = 3`, false, migrations.ErrBehind},
		{"behind, newer allowed", `DELETE FROM notify_schema_migrations WHERE version = 3`, true, migrations.ErrBehind},
		{"changed, newer allowed", `UPDATE notify_schema_migrations SET checksum = 'x' WHERE version = 1`, true, migrations.ErrChanged},
		{"ahead", `INSERT INTO notify_schema_migrations (version, name, checksum) VALUES (999, '0999_x.sql', 'x')`, false, migrations.ErrAhead},
		{"ahead, newer allowed", `INSERT INTO notify_schema_migrations (version, name, checksum) VALUES (999, '0999_x.sql', 'x')`, true, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := pgtest.New(t)
			if _, err := db.Admin.Exec(t.Context(), tc.tamper); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(func(k string) string {
				return map[string]string{
					"NOTIFY_PG_DSN": dsnOf(db.Owner), "NOTIFY_REDIS_URL": fmt.Sprintf("redis://%s/%d", redisOpt.Addr, redisOpt.DB),
					"NOTIFY_REALM_BINDINGS": "p=local", "NOTIFY_RECIPIENT_JWKS": "local=https://host.example.test/jwks.json",
					"NOTIFY_HTTP_ADDR": "127.0.0.1:0", "NOTIFY_GRPC_ADDR": "127.0.0.1:0", "NOTIFY_METRICS_ADDR": "off",
					"NOTIFY_ALLOW_NEWER_SCHEMA": strconv.FormatBool(tc.allowNewer),
				}[k]
			})
			if err != nil {
				t.Fatal(err)
			}
			svc, err := Build(t.Context(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if svc != nil {
				svc.Close()
			}
			if !errors.Is(err, tc.want) {
				t.Errorf("Build = %v, want %v", err, tc.want)
			}
		})
	}
}

// `notifyd migrate` brings an empty database to the schema, with the database's address and nothing else
// configured; anything else on the command line is refused before anything is touched.
func TestTheMigrateCommandBuildsTheSchema(t *testing.T) {
	t.Parallel()
	db := pgtest.NewBare(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	env := func(dsn string) func(string) string {
		return func(k string) string { return map[string]string{"NOTIFY_PG_DSN": dsn}[k] }
	}
	if code := run(t.Context(), []string{"nonsense"}, env(dsnOf(db.Owner)), log); code != 2 {
		t.Errorf("an unknown command exits %d, want 2", code)
	}
	if code := run(t.Context(), []string{"migrate"}, env(""), log); code != 2 {
		t.Errorf("migrate with no database exits %d, want 2", code)
	}
	if err := migrations.Check(t.Context(), db.Owner); !errors.Is(err, migrations.ErrBehind) {
		t.Fatalf("Check before = %v, want nothing applied by the refusals", err)
	}
	for range 2 {
		if code := run(t.Context(), []string{"migrate"}, env(dsnOf(db.Owner)), log); code != 0 {
			t.Fatalf("migrate exits %d, want 0", code)
		}
	}
	if err := migrations.Check(t.Context(), db.Owner); err != nil {
		t.Errorf("Check after = %v, want the schema", err)
	}
}

// R-08. The service writes the access log of its REST surface to the log everything else goes to.
func TestTheServiceLogsItsRequests(t *testing.T) {
	t.Parallel()
	var out syncLog
	w := startServiceWith(t, serviceOpts{logTo: &out})
	if status, _ := httpGet(t, "http://"+w.svc.HTTPAddr()+"/notifications/unread-count?token=hunter2"); status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", status)
	}
	if err := eventually(5*time.Second, func() error {
		if !strings.Contains(out.String(), `"route":"/notifications/unread-count"`) {
			return errors.New("no access line yet")
		}
		return nil
	}); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	if strings.Contains(out.String(), "hunter2") {
		t.Errorf("the log holds the query: %s", out.String())
	}
}

type syncLog struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncLog) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncLog) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// cutter is a TCP forwarder that can be cut, standing for a dependency that stops answering.
type cutter struct {
	ln    net.Listener
	mu    sync.Mutex
	conns []net.Conn
	cut   bool
}

func newCutter(t *testing.T) (via func(string) string, cut func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &cutter{ln: ln}
	t.Cleanup(c.cutAll)
	return func(target string) string {
		go func() {
			for {
				in, err := ln.Accept()
				if err != nil {
					return
				}
				out, err := net.Dial("tcp", target)
				if err != nil || !c.hold(in, out) {
					_ = in.Close()
					continue
				}
				go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
				go func() { _, _ = io.Copy(in, out); _ = in.Close() }()
			}
		}()
		return ln.Addr().String()
	}, c.cutAll
}

func (c *cutter) hold(conns ...net.Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conns = append(c.conns, conns...)
	return !c.cut
}

func (c *cutter) cutAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut = true
	_ = c.ln.Close()
	for _, conn := range c.conns {
		_ = conn.Close()
	}
}

// R-10. Losing Redis costs speed and not correctness, so it does not take the replica out of service:
// /readyz stays 200 and says Redis is degraded, and the inbox still answers.
func TestTheServiceStaysReadyWithoutRedis(t *testing.T) {
	t.Parallel()
	via, cut := newCutter(t)
	w := startServiceWith(t, serviceOpts{redisVia: via})
	ready := func() (int, string) {
		r, err := http.Get("http://" + w.svc.HTTPAddr() + "/readyz")
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		b, _ := io.ReadAll(r.Body)
		return r.StatusCode, string(b)
	}
	if code, body := ready(); code != 200 || strings.Contains(body, "degraded") {
		t.Fatalf("readyz = %d %s, want 200 with nothing degraded", code, body)
	}
	cut()
	if code, body := ready(); code != 200 || !strings.Contains(body, `"degraded":["redis"]`) {
		t.Fatalf("readyz with Redis gone = %d %s, want 200 naming redis as degraded", code, body)
	}
}

// R-18, D65. A service that owns nothing does everything a service does: the scenario and an erasure, which
// between them write and delete every table a recipient is in, and provisioning, which the owner's address is for.
// The role it serves as cannot switch isolation off.
func TestTheServiceServesAsARoleThatDoesNotOwnTheSchema(t *testing.T) {
	t.Parallel()
	var out syncLog
	// The months ahead are made by the maintenance, as the owner: the next one is dropped first, so that there
	// is one to make.
	next := time.Date(time.Now().UTC().Year(), time.Now().UTC().Month()+1, 1, 0, 0, 0, 0, time.UTC)
	partition := fmt.Sprintf("notifications_%04dm%02d", next.Year(), int(next.Month()))
	w := startServiceWith(t, serviceOpts{email: true, twoRoles: true, logTo: &out, before: func(db *pgtest.DB) {
		if _, err := db.Owner.Exec(t.Context(), "DROP TABLE "+partition); err != nil {
			t.Fatalf("drop %s: %v", partition, err)
		}
	}})
	if failedAt, err := w.scenario(false); err != nil {
		t.Fatalf("the scenario failed at %q: %v", failedAt, err)
	}
	if err := eventually(10*time.Second, func() error {
		var exists bool
		if err := w.db.Admin.QueryRow(t.Context(), `SELECT to_regclass($1) IS NOT NULL`, partition).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%s is not there", partition)
		}
		return nil
	}); err != nil {
		t.Errorf("provisioning as the owner: %v", err)
	}
	req, _ := http.NewRequest(http.MethodPost, "http://"+w.svc.HTTPAddr()+"/admin/erasure",
		strings.NewReader(`{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"ada"}}`))
	req.Header.Set("Authorization", "Bearer operator-secret")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(r.Body)
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Errorf("erasure = %d %s, want 200", r.StatusCode, body)
	}
	if _, err := w.db.App.Exec(t.Context(), `ALTER TABLE notifications NO FORCE ROW LEVEL SECURITY`); err == nil {
		t.Error("the serving role switched FORCE off: it owns the table")
	}
	if log := out.String(); strings.Contains(log, "permission denied") || strings.Contains(log, "42501") {
		t.Errorf("the service was refused something it needs:\n%s", log)
	}
	if log := out.String(); strings.Contains(log, "owns the schema") {
		t.Errorf("warned that the serving role owns the schema, and it does not:\n%s", log)
	}
}

// R-18. A serving role that owns the schema is told: it can switch off what isolates its recipients.
func TestTheServiceWarnsWhenTheServingRoleOwnsTheSchema(t *testing.T) {
	t.Parallel()
	var out syncLog
	startServiceWith(t, serviceOpts{logTo: &out})
	if !strings.Contains(out.String(), "owns the schema") {
		t.Errorf("no warning that the role can disable row-level security:\n%s", out.String())
	}
}

// R-18. The owner's address must be an owner's: a role that cannot make a partition, or one that bypasses
// row-level security, is refused at startup and not at the first month that is missing. A process that runs no
// maintenance does not use it.
func TestTheServiceChecksTheOwnersRole(t *testing.T) {
	t.Parallel()
	db := pgtest.New(t)
	redisOpt := redistest.New(t).Client.Options()
	for name, tc := range map[string]struct {
		role, owner string
		want        string // empty: it starts
	}{
		"a role that owns nothing": {"all", dsnOf(db.App), "does not own"},
		"a superuser":              {"all", dsnOf(db.Admin), "row-level security"},
		"an api process":           {"api", dsnOf(db.App), ""},
		"the owner":                {"worker", dsnOf(db.Owner), ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := LoadConfig(func(k string) string {
				return map[string]string{
					"NOTIFY_PG_DSN": dsnOf(db.App), "NOTIFY_PG_OWNER_DSN": tc.owner, "NOTIFY_ROLE": tc.role,
					"NOTIFY_REDIS_URL":      fmt.Sprintf("redis://%s/%d", redisOpt.Addr, redisOpt.DB),
					"NOTIFY_REALM_BINDINGS": "p=local", "NOTIFY_RECIPIENT_JWKS": "local=https://host.example.test/jwks.json",
					"NOTIFY_HTTP_ADDR": "127.0.0.1:0", "NOTIFY_GRPC_ADDR": "127.0.0.1:0", "NOTIFY_METRICS_ADDR": "off",
				}[k]
			})
			if err != nil {
				t.Fatal(err)
			}
			svc, err := Build(t.Context(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if svc != nil {
				svc.Close()
			}
			switch {
			case tc.want == "" && err != nil:
				t.Errorf("Build = %v, want it to start", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Errorf("Build = %v, want a refusal saying %q", err, tc.want)
			}
		})
	}
}

// R-18. `notifyd migrate` applies the schema as the owner when the owner's address is given, and it is the
// owner's tables that the application role is then granted.
func TestTheMigrateCommandPrefersTheOwnersAddress(t *testing.T) {
	t.Parallel()
	db := pgtest.NewBare(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if code := run(t.Context(), []string{"migrate"}, env(map[string]string{"NOTIFY_PG_DSN": dsnOf(db.App)}), log); code != 1 {
		t.Errorf("migrate as a role that may create nothing exits %d, want 1", code)
	}
	both := map[string]string{"NOTIFY_PG_DSN": dsnOf(db.App), "NOTIFY_PG_OWNER_DSN": dsnOf(db.Owner)}
	if code := run(t.Context(), []string{"migrate"}, env(both), log); code != 0 {
		t.Fatalf("migrate exits %d, want 0: the owner's address is the one that migrates", code)
	}
	if err := migrations.Check(t.Context(), db.App); err != nil {
		t.Errorf("Check as the application role = %v, want the schema, readable by it", err)
	}
	if code := run(t.Context(), []string{"migrate"}, env(map[string]string{"NOTIFY_PG_OWNER_DSN": dsnOf(db.Owner)}), log); code != 0 {
		t.Errorf("migrate with the owner's address alone exits %d, want 0", code)
	}
}

// R-19, D66. The service keeps topics for a while, and a registration through it is seen by its very next call:
// the catalog writes through the cache the surfaces read.
func TestATopicChangedThroughTheServiceIsSeenAtOnce(t *testing.T) {
	t.Parallel()
	w := startService(t, false)
	def := domain.TopicDef{DefaultChannels: []domain.ChannelKind{"in_app"}, DefaultPriority: domain.PriorityInfo}
	send := func(key string, priority domain.Priority) {
		t.Helper()
		def.DefaultPriority = priority
		if _, err := w.catalog.UpsertTopic(t.Context(), "changing", def); err != nil {
			t.Fatalf("register: %v", err)
		}
		if _, err := w.sender.Notify(t.Context(), domain.Notification{Tenant: wsTenant, Recipient: ada, Topic: "changing", IdemKey: key, Title: "Hi"}); err != nil {
			t.Fatalf("Notify: %v", err)
		}
		var got string
		if err := w.db.Admin.QueryRow(t.Context(), `SELECT priority FROM notifications WHERE idem_key = $1`, key).Scan(&got); err != nil || got != string(priority) {
			t.Fatalf("%s was stored with priority %q, %v, want %q", key, got, err, priority)
		}
	}
	send("k1", domain.PriorityInfo)
	send("k2", domain.PriorityCritical)
}

// D68. A producer that reuses a key is told, over gRPC, and an operator can alarm on it.
func TestAReusedKeyIsSaidToTheProducerAndScrapedFromMetrics(t *testing.T) {
	t.Parallel()
	w := startService(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	def := domain.TopicDef{DefaultChannels: []domain.ChannelKind{"in_app"}, DefaultPriority: domain.PriorityInfo}
	if _, err := w.catalog.UpsertTopic(ctx, "build_done", def); err != nil {
		t.Fatal(err)
	}
	note := domain.Notification{Tenant: wsTenant, Recipient: ada, Topic: "build_done", IdemKey: "build", Title: "Build 1 is done"}
	if r, err := w.sender.Notify(ctx, note); err != nil || !r.Applied {
		t.Fatalf("Notify = %+v, %v, want applied", r, err)
	}
	note.Title = "Build 2 is done"
	if r, err := w.sender.Notify(ctx, note); err != nil || r.Applied || !r.ContentMismatch {
		t.Fatalf("Notify under a spent key = %+v, %v, want a replay that reports the mismatch", r, err)
	}
	code, body := httpGet(t, "http://"+w.svc.MetricsAddr()+"/metrics")
	if want := `notify_idempotency_mismatch_total{realm="local"} 1`; code != http.StatusOK || !strings.Contains(body, want) {
		t.Errorf("/metrics = %d with no %q", code, want)
	}
}

// R-32. A scraper can tell which build answers it.
func TestTheServiceSaysWhichBuildItIsInMetrics(t *testing.T) {
	t.Parallel()
	w := startService(t, false)
	code, body := httpGet(t, "http://"+w.svc.MetricsAddr()+"/metrics")
	want := `notify_build_info{goversion="` + runtime.Version() + `",version="` + version() + `"} 1`
	if code != http.StatusOK || !strings.Contains(body, want) {
		t.Errorf("/metrics = %d with no %q", code, want)
	}
}

// R-03. A stop can reach a server before the goroutine that serves it has run, so a SIGTERM during a start is
// still a clean stop. The servers are stopped here first, which is what that order leaves behind.
func TestAStopThatArrivesBeforeTheListenersServeIsClean(t *testing.T) {
	t.Parallel()
	w := startServiceWith(t, serviceOpts{unstarted: true})
	_ = w.svc.httpSrv.Close()
	w.svc.grpcSrv.Stop()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.svc.Run(ctx); err != nil {
		t.Errorf("Run = %v, want a clean stop", err)
	}
}
