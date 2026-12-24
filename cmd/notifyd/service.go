package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/smtp"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	notify "github.com/truongpx396/intel-notification"
	"github.com/truongpx396/intel-notification/adapters/driven/cache"
	"github.com/truongpx396/intel-notification/adapters/driven/channel/email"
	"github.com/truongpx396/intel-notification/adapters/driven/channel/inapp"
	"github.com/truongpx396/intel-notification/adapters/driven/channel/providers"
	"github.com/truongpx396/intel-notification/adapters/driven/channel/webhook"
	"github.com/truongpx396/intel-notification/adapters/driven/metrics/prometheus"
	"github.com/truongpx396/intel-notification/adapters/driven/postgres"
	"github.com/truongpx396/intel-notification/adapters/driven/redis"
	"github.com/truongpx396/intel-notification/adapters/driven/secrets"
	"github.com/truongpx396/intel-notification/adapters/driving/auth"
	"github.com/truongpx396/intel-notification/adapters/driving/grpcclient"
	"github.com/truongpx396/intel-notification/adapters/driving/grpcserver"
	"github.com/truongpx396/intel-notification/adapters/driving/httpapi"
	"github.com/truongpx396/intel-notification/adapters/driving/natsingest"
	"github.com/truongpx396/intel-notification/adapters/driving/route"
	"github.com/truongpx396/intel-notification/app"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/migrations"
	"github.com/truongpx396/intel-notification/ports"
)

// Service is the assembled process: its listeners, and the loops it runs.
type Service struct {
	cfg Config
	log *slog.Logger

	pool *pgxpool.Pool
	rdb  *goredis.Client

	httpSrv *http.Server
	httpLn  net.Listener
	grpcSrv *grpc.Server
	health  *health.Server
	grpcLn  net.Listener
	// metricsSrv serves /metrics apart from the surfaces, so what a scraper reads is never reachable
	// where a recipient is.
	metricsSrv *http.Server
	metricsLn  net.Listener
	loops      []namedLoop
	closers    []func()
	closeOne   sync.Once
}

type namedLoop struct {
	name string
	run  func(context.Context) error
}

// MetricsAddr is where /metrics is served, once Build has returned; empty when it is off.
func (s *Service) MetricsAddr() string {
	if s.metricsLn == nil {
		return ""
	}
	return s.metricsLn.Addr().String()
}

// HTTPAddr is where the REST surface listens, once Build has returned; empty for a role with none.
func (s *Service) HTTPAddr() string {
	if s.httpLn == nil {
		return ""
	}
	return s.httpLn.Addr().String()
}

// GRPCAddr is where the producer surface listens; empty for a role with none.
func (s *Service) GRPCAddr() string {
	if s.grpcLn == nil {
		return ""
	}
	return s.grpcLn.Addr().String()
}

// Build assembles the service from cfg: it connects, checks what must hold before anything is served, and
// returns a Service that has bound its listeners and started nothing. It refuses to run as a database role
// that bypasses row-level security, because tenant isolation is held by the schema and not by a call site,
// and a role that skips the schema's policies holds none of it (constitution VII, D17).
func Build(ctx context.Context, cfg Config, log *slog.Logger) (*Service, error) {
	s := &Service{cfg: cfg, log: log}
	ok := false
	defer func() {
		if !ok {
			s.Close()
		}
	}()

	// -- stores
	pool, err := pgxpool.New(ctx, cfg.Engine.StoreDSN)
	if err != nil {
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	s.pool = pool
	s.closers = append(s.closers, pool.Close)
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("no answer from PostgreSQL: %w", err)
	}
	role, err := s.checkRole(ctx, pool, "NOTIFY_PG_DSN")
	if err != nil {
		return nil, err
	}
	if err := s.checkSchema(ctx); err != nil {
		return nil, err
	}
	if role.mayOwn && !role.privileged {
		log.Warn("the database role owns the schema, or may become the role that does: it can switch row-level security off. Serve as a role that only reads and writes, and give NOTIFY_PG_OWNER_DSN for the partitions (docs/security.md)", "role", role.name)
	}
	redisOpt, err := goredis.ParseURL(cfg.Engine.RedisURL)
	if err != nil {
		return nil, fmt.Errorf("NOTIFY_REDIS_URL is not a Redis URL: %w", err)
	}
	s.rdb = goredis.NewClient(redisOpt)
	s.closers = append(s.closers, func() { _ = s.rdb.Close() })
	if err := s.rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("no answer from Redis: %w", err)
	}

	engine := cfg.Engine.WithDefaults()
	pgOpts := []postgres.Option{postgres.WithDefaultLocale(engine.DefaultLocale), postgres.WithTemplateTTL(catalogTTL)}
	if engine.ListenNotify {
		pgOpts = append(pgOpts, postgres.WithNotify())
	}
	// Only the maintenance makes and drops partitions, and a process without it never holds the owner.
	if cfg.OwnerDSN != "" && cfg.Role != "api" {
		owner, err := s.ownerPool(ctx)
		if err != nil {
			return nil, err
		}
		pgOpts = append(pgOpts, postgres.WithOwnerPool(owner))
	}
	pg := postgres.NewAll(pool, pgOpts...)
	topics := cache.NewTopics(pg.Topics, pg.Topics, catalogTTL)
	var clock ports.Clock = ports.SystemClock{}
	fault := func(what string) func(error) {
		return func(err error) { log.Error(what, "error", err.Error()) }
	}
	stream := redis.NewStream(s.rdb)
	s.closers = append(s.closers, func() { _ = stream.Close() }) // before the client: closers run last first
	precheck := redis.NewPreCheck(s.rdb, redis.WithMaxTTL(engine.PreCheckTTL),
		redis.WithErrorHandler(func(op string, err error) { log.Warn("pre-check", "op", op, "error", err.Error()) }))
	quota := redis.NewQuota(s.rdb, pg.Quotas,
		redis.WithQuotaErrorHandler(func(op string, err error) { log.Warn("quota", "op", op, "error", err.Error()) }))

	// -- credentials and the channels built from them
	resolver := secrets.New()
	links, signer, err := s.unsubscribe(ctx, resolver, clock)
	if err != nil {
		return nil, err
	}
	mgr := providers.NewManager(pg.Providers, resolver, providerFactories(links))
	mgr.Register(inapp.New(stream))
	if err := mgr.Reload(ctx); err != nil {
		return nil, err
	}
	for _, st := range mgr.Report() {
		if st.Available {
			log.Info("provider ready", "realm", st.Realm, "channel", st.Channel, "provider", st.Provider)
		} else {
			// The reference and the reason; never the credential.
			log.Warn("provider unavailable", "realm", st.Realm, "channel", st.Channel, "provider", st.Provider, "secret_ref", st.SecretRef, "reason", st.Reason)
		}
	}
	channels := mgr.Registry()
	s.loops = append(s.loops, namedLoop{"provider refresh", func(ctx context.Context) error {
		ticker := time.NewTicker(cfg.ProviderRefresh)
		defer ticker.Stop()
		mgr.Run(ctx, ticker.C, fault("reload the providers"))
		return nil
	}})

	// -- the host's directories, one per realm that has one
	var audience ports.AudienceResolver
	if len(cfg.DirectoryAddrs) > 0 {
		conns := map[domain.Realm]grpc.ClientConnInterface{}
		for realm, addr := range cfg.DirectoryAddrs {
			creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
			if !cfg.DirectoryTLS {
				creds = insecure.NewCredentials()
			}
			conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
			if err != nil {
				return nil, fmt.Errorf("the Directory of realm %q at %s: %w", realm, addr, err)
			}
			s.closers = append(s.closers, func() { _ = conn.Close() })
			conns[realm] = conn
		}
		audience = grpcclient.NewDirectory(conns)
	}

	// -- what is counted, and where a scraper reads it
	var metrics ports.Metrics // nil: NOTIFY_METRICS_ADDR is off, and nothing is counted
	if cfg.MetricsAddr != "" {
		series := prometheus.New()
		metrics = series
		series.Gauge(domain.MetricBuildInfo, 1, map[string]string{domain.LabelVersion: version(), domain.LabelGoVersion: runtime.Version()})
		if err := s.serveMetrics(ctx, series.Handler()); err != nil {
			return nil, err
		}
	}

	// -- the workers
	var waker ports.Waker
	if cfg.Role != "api" {
		dispatcher, err := app.NewDispatcher(engine, app.Deps{
			Channels: channels, Topics: topics, Renderer: pg.Templates, Addresses: pg.Addresses,
			Store: pg.Store, Queue: pg.Queue, Suppressions: pg.Suppressions, Quotas: quota, QuotaPolicies: pg.Quotas,
			Clock: clock, Listener: s.listener(engine, pool), Metrics: metrics,
		}, app.WithErrorHandler(fault("dispatcher")))
		if err != nil {
			return nil, fmt.Errorf("build the dispatcher: %w", err)
		}
		waker = dispatcher
		maintenance, err := app.NewMaintenance(engine, app.Deps{Maintenance: pg.Maintenance, Clock: clock, Metrics: metrics},
			app.WithMaintenanceErrorHandler(fault("maintenance")),
			app.WithPreflightWarningHandler(func(w domain.PreflightWarning) { log.Warn("database preflight", "code", w.Code, "message", w.Message) }))
		if err != nil {
			return nil, fmt.Errorf("build the maintenance jobs: %w", err)
		}
		flusher, err := app.NewDigestFlusher(engine, app.Deps{Digests: pg.Digests, Maintenance: pg.Maintenance, Clock: clock, Metrics: metrics}, app.WithFlushErrorHandler(fault("digest flush")))
		if err != nil {
			return nil, fmt.Errorf("build the digest flusher: %w", err)
		}
		expander, err := app.NewBroadcastExpander(engine, app.Deps{
			Channels: channels, Topics: topics, Prefs: pg.Prefs, Quotas: quota, QuotaPolicies: pg.Quotas,
			Audience: audience, Store: pg.Store, Waker: waker, Clock: clock, Metrics: metrics,
		}, app.WithBroadcastErrorHandler(fault("broadcast expansion")))
		if err != nil {
			return nil, fmt.Errorf("build the broadcast expander: %w", err)
		}
		s.loops = append(s.loops,
			namedLoop{"dispatcher", dispatcher.Run}, namedLoop{"maintenance", maintenance.Run},
			namedLoop{"digest flush", flusher.Run}, namedLoop{"broadcast expansion", expander.Run})
	}

	// -- the surfaces
	if cfg.Role != "worker" {
		if err := s.surfaces(ctx, pg, topics, channels, stream, precheck, quota, audience, signer, clock, waker, metrics, resolver, fault); err != nil {
			return nil, err
		}
	}
	ok = true
	return s, nil
}

// listenTCP binds addr. ctx bounds the bind, a name lookup included, and not the listener.
func listenTCP(ctx context.Context, addr string) (net.Listener, error) {
	var lc net.ListenConfig
	return lc.Listen(ctx, "tcp", addr)
}

// serveMetrics binds the listener /metrics is served on. It has no authentication: what it says is
// counts by channel, route and outcome, and nothing of a recipient, and it belongs on an internal network.
func (s *Service) serveMetrics(ctx context.Context, handler http.Handler) error {
	ln, err := listenTCP(ctx, s.cfg.MetricsAddr)
	if err != nil {
		return fmt.Errorf("listen on %s for metrics: %w", s.cfg.MetricsAddr, err)
	}
	s.metricsLn = ln
	s.closers = append(s.closers, func() { _ = ln.Close() })
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", handler)
	s.metricsSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute,
		ErrorLog: slog.NewLogLogger(s.log.Handler(), slog.LevelError)}
	return nil
}

// ownerPool connects NOTIFY_PG_OWNER_DSN, and refuses a role that could not make a partition: found here, and
// not by the first notification of a month that is not there.
func (s *Service) ownerPool(ctx context.Context) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, s.cfg.OwnerDSN)
	if err != nil {
		return nil, fmt.Errorf("NOTIFY_PG_OWNER_DSN: connect to PostgreSQL: %w", err)
	}
	s.closers = append(s.closers, pool.Close)
	role, err := s.checkRole(ctx, pool, "NOTIFY_PG_OWNER_DSN")
	if err != nil {
		return nil, err
	}
	if !role.owns {
		return nil, fmt.Errorf("NOTIFY_PG_OWNER_DSN connects as %q, which does not own the schema: connect as the role that ran `notifyd migrate`", role.name)
	}
	return pool, nil
}

// dbRole is what matters of the role a pool connects as.
type dbRole struct {
	name       string
	privileged bool // a superuser, or one that bypasses row-level security
	owns       bool // it has the privileges of the tables' owner
	mayOwn     bool // it has them, or may take them on with SET ROLE
}

// checkRole reads the role of pool, the one setting names, and refuses one that skips row-level security.
func (s *Service) checkRole(ctx context.Context, pool *pgxpool.Pool, setting string) (dbRole, error) {
	var r dbRole
	err := pool.QueryRow(ctx, `
SELECT current_user::text, r.rolsuper OR r.rolbypassrls,
       EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = to_regclass('notifications') AND pg_has_role(c.relowner, 'USAGE')),
       EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = to_regclass('notifications') AND pg_has_role(c.relowner, 'MEMBER'))
  FROM pg_roles r WHERE r.rolname = current_user`).Scan(&r.name, &r.privileged, &r.owns, &r.mayOwn)
	if err != nil {
		return r, fmt.Errorf("%s: read the database role: %w", setting, err)
	}
	switch {
	case !r.privileged:
		return r, nil
	case s.cfg.AllowPrivilegedRole:
		s.log.Warn("the database role bypasses row-level security: tenant isolation is NOT held", "setting", setting, "role", r.name)
		return r, nil
	}
	return r, fmt.Errorf("%s: the database role %q is a superuser or bypasses row-level security, so the schema's tenant isolation would not hold: connect as a role with neither (docs/security.md), or set NOTIFY_ALLOW_PRIVILEGED_DB_ROLE for a throwaway development database", setting, r.name)
}

// checkSchema refuses a database whose schema is not the one this build carries (D61): a missing table or
// policy is found here and not by the request that needs it. A database a newer build migrated is refused
// too, unless the operator says to start anyway.
func (s *Service) checkSchema(ctx context.Context) error {
	err := migrations.Check(ctx, s.pool)
	if errors.Is(err, migrations.ErrAhead) && s.cfg.AllowNewerSchema {
		s.log.Warn("the database is ahead of this build: started because NOTIFY_ALLOW_NEWER_SCHEMA is set", "error", err.Error())
		return nil
	}
	if err != nil {
		return fmt.Errorf("the database schema: %w", err)
	}
	return nil
}

// listener is the LISTEN end of the dispatcher's wakeups, when the configuration asks for one.
func (s *Service) listener(engine notify.Config, pool *pgxpool.Pool) ports.WakeSource {
	if !engine.ListenNotify {
		return nil
	}
	return postgres.NewListener(pool)
}

// unsubscribe builds what signs and carries the one-click unsubscribe links (D34): the signer, from the keys
// the configuration references, and the links the email channel puts in a message. Without keys there is no
// signer, no link, and no email provider can be built: sending without the unsubscribe headers is the
// compliance failure, so the provider is reported unavailable and says why.
func (s *Service) unsubscribe(ctx context.Context, resolver ports.SecretResolver, clock ports.Clock) (email.UnsubscribeLinks, *domain.UnsubscribeSigner, error) {
	if len(s.cfg.UnsubscribeKeys) == 0 {
		s.log.Warn("NOTIFY_UNSUBSCRIBE_KEYS is not set: no unsubscribe link can be made, so email providers are unavailable")
		return nil, nil, nil
	}
	keys := map[string][]byte{}
	for _, k := range s.cfg.UnsubscribeKeys {
		secret, err := resolver.Resolve(ctx, k.Ref)
		if err != nil {
			return nil, nil, fmt.Errorf("the unsubscribe key %q: %w", k.ID, err)
		}
		keys[k.ID] = []byte(secret)
	}
	signer, err := domain.NewUnsubscribeSigner(s.cfg.UnsubscribeKeys[0].ID, keys, domain.MinUnsubscribeTTL)
	if err != nil {
		return nil, nil, fmt.Errorf("the unsubscribe signer: %w", err)
	}
	if s.cfg.PublicURL == "" {
		return nil, signer, errors.New("NOTIFY_PUBLIC_URL is required with NOTIFY_UNSUBSCRIBE_KEYS: an unsubscribe link must point at the REST surface as it is reached from outside")
	}
	var opts []email.LinksOption
	if s.cfg.AllowInsecureHTTP {
		opts = append(opts, email.AllowInsecureHTTP())
	}
	links, err := email.NewSignedLinks(signer, s.cfg.PublicURL, clock, opts...)
	if err != nil {
		return nil, nil, err
	}
	return links, signer, nil
}

// providerFactories is what each provider name in channel_providers builds. A new provider is a factory
// here and a row there, and nothing in fan-out, persistence or preferences knows its name (NR-016).
func providerFactories(links email.UnsubscribeLinks, extra ...email.SMTPOption) map[string]providers.Factory {
	needLinks := func() error {
		if links == nil {
			return errors.New("no unsubscribe link can be made: set NOTIFY_UNSUBSCRIBE_KEYS and NOTIFY_PUBLIC_URL")
		}
		return nil
	}
	str := func(m map[string]any, key string) string { v, _ := m[key].(string); return v }
	flag := func(m map[string]any, key string) bool { v, _ := m[key].(bool); return v }
	return map[string]providers.Factory{
		"smtp": func(sp providers.Spec) (ports.Channel, error) {
			if err := needLinks(); err != nil {
				return nil, err
			}
			opts := slices.Clone(extra)
			if flag(sp.Config, "require_tls") {
				opts = append(opts, email.WithSMTPRequireTLS())
			}
			auth, err := smtpAuth(sp)
			if err != nil {
				return nil, err
			}
			if auth != nil {
				opts = append(opts, email.WithSMTPAuth(auth))
			}
			mailer, err := email.NewSMTP(str(sp.Config, "addr"), str(sp.Config, "from"), opts...)
			if err != nil {
				return nil, err
			}
			return email.New(mailer, links), nil
		},
		"resend": func(sp providers.Spec) (ports.Channel, error) {
			if err := needLinks(); err != nil {
				return nil, err
			}
			var opts []email.ResendOption
			if base := str(sp.Config, "base_url"); base != "" {
				opts = append(opts, email.WithResendBaseURL(base))
			}
			mailer, err := email.NewResend(sp.Secret, str(sp.Config, "from"), opts...)
			if err != nil {
				return nil, err
			}
			return email.New(mailer, links), nil
		},
		"webhook": func(sp providers.Spec) (ports.Channel, error) {
			return webhook.New(sp.Secret)
		},
	}
}

// smtpAuth is how an smtp row signs in to its relay: config.username with the row's credential as the
// password, or neither. It is refused without require_tls, so a network that strips the STARTTLS offer
// gets nothing: net/smtp itself would send the password in clear to a relay it takes for local.
func smtpAuth(sp providers.Spec) (smtp.Auth, error) {
	value, given := sp.Config["username"]
	username, isText := value.(string)
	switch {
	case given && (!isText || username == ""):
		return nil, errors.New("config.username must be a non-empty string")
	case username == "" && sp.Secret == "":
		return nil, nil
	case username == "":
		return nil, errors.New("the row has a secret_ref and no config.username to sign in with")
	case sp.Secret == "":
		return nil, errors.New("config.username needs a password: set the row's secret_ref")
	}
	if required, _ := sp.Config["require_tls"].(bool); !required {
		return nil, errors.New("signing in needs config.require_tls, so the password cannot go in clear")
	}
	addr, _ := sp.Config["addr"].(string)
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("config.addr %q is not host:port", addr)
	}
	return smtp.PlainAuth("", username, sp.Secret, host), nil
}

// surfaces builds the REST and gRPC servers and binds their listeners.
func (s *Service) surfaces(ctx context.Context, pg *postgres.All, topics *cache.Topics, channels ports.ChannelRegistry, stream *redis.Stream,
	precheck ports.PreCheck, quota ports.QuotaCounter, audience ports.AudienceResolver, signer *domain.UnsubscribeSigner, clock ports.Clock, waker ports.Waker, metrics ports.Metrics,
	resolver ports.SecretResolver, fault func(string) func(error)) error {
	cfg, log := s.cfg, s.log
	engine := cfg.Engine.WithDefaults()

	// One Notifier per realm a producer is bound to: its realm is its configuration (NR-009), and the call
	// picks the engine by the realm its caller is bound to.
	notifiers := map[domain.Realm]ports.Notifier{}
	for _, realm := range cfg.Bindings.Realms() {
		rcfg := engine
		rcfg.Realm = realm
		n, err := app.NewNotifier(rcfg, app.Deps{
			Channels: channels, Topics: topics, Prefs: pg.Prefs, Quotas: quota, QuotaPolicies: pg.Quotas,
			Audience: audience, Store: pg.Store, Queue: pg.Queue, PreCheck: precheck, Waker: waker, Clock: clock,
			Metrics: metrics,
		})
		if err != nil {
			return fmt.Errorf("build the Notifier of realm %q: %w", realm, err)
		}
		notifiers[realm] = n
	}
	pick := auth.Route(notifiers)
	if cfg.NATSURL != "" {
		if err := s.ingest(ctx, notifiers, pg.Poison); err != nil {
			return err
		}
	}

	inbox, err := app.NewInbox(engine, app.Deps{
		Channels: channels, Inbox: pg.Inbox, Prefs: pg.Prefs, Renderer: pg.Templates, Topics: topics,
		UnsubscribeSigner: signer, Clock: clock,
	})
	if err != nil {
		return fmt.Errorf("build the Inbox: %w", err)
	}
	admin, err := app.NewAdmin(engine, app.Deps{Channels: channels, Maintenance: pg.Maintenance, Prefs: pg.Prefs, Topics: topics, Waker: waker, PreCheck: precheck})
	if err != nil {
		return fmt.Errorf("build Admin: %w", err)
	}
	reads, err := app.NewOperator(engine, app.Deps{Channels: channels, OperatorStore: pg.Operator, Topics: topics})
	if err != nil {
		return fmt.Errorf("build the operator's reads: %w", err)
	}
	catalog, err := app.NewCatalog(app.Deps{Channels: channels, TopicWriter: topics, TemplateWriter: pg.Templates, AddressWriter: pg.Addresses})
	if err != nil {
		return fmt.Errorf("build the Catalog: %w", err)
	}
	// The transports are handed ports and not the use-cases behind them: the transport never sees an app type.
	var (
		catalogPort ports.Catalog       = catalog
		adminPort   ports.Admin         = admin
		readsPort   ports.OperatorReads = reads
	)

	// -- who may call
	keys, err := auth.NewKeys(cfg.RecipientJWKS, s.keyOptions()...)
	if err != nil {
		return fmt.Errorf("NOTIFY_RECIPIENT_JWKS: %w", err)
	}
	var recipientOpts []auth.RecipientOption
	if cfg.RecipientAud != "" {
		recipientOpts = append(recipientOpts, auth.WithAudience(cfg.RecipientAud))
	}
	recipientOpts = append(recipientOpts, auth.WithRefusalHandler(func(err error) { log.Info("recipient token refused", "reason", err.Error()) }))
	recipients := auth.NewRecipients(keys, recipientOpts...)

	tokens := map[string]domain.Realm{}
	for _, ot := range cfg.OperatorTokens {
		token, err := resolver.Resolve(ctx, ot.Ref)
		if err != nil {
			return fmt.Errorf("the operator token of realm %q: %w", ot.Realm, err)
		}
		tokens[token] = ot.Realm
	}
	operators, err := auth.NewOperators(tokens)
	if err != nil {
		return fmt.Errorf("NOTIFY_OPERATOR_TOKENS: %w", err)
	}

	// -- REST
	httpDeps := httpapi.Deps{
		Inbox: inbox, Notifier: &route.Notifier{Route: pick}, Admin: admin, Catalog: catalogPort, Reads: readsPort, Stream: stream,
		Identify: recipients.Identify,
		Ready: []httpapi.Check{
			{Name: "postgres", Run: s.pool.Ping},
			// Without Redis the pre-check misses, quotas fail open and the live stream answers 503 on its
			// own; nothing is lost or sent twice. Out of the load balancer, every Notify and every inbox
			// read would fail with it (D62).
			{Name: "redis", Degrades: true, Run: func(ctx context.Context) error { return s.rdb.Ping(ctx).Err() }},
			httpapi.PartitionsCheck(pg.Maintenance, clock),
		},
	}
	if len(tokens) > 0 {
		httpDeps.Operator = operators.Authenticate
	}
	webhooks, err := s.resendWebhooks(ctx, resolver, pg, clock)
	if err != nil {
		return err
	}
	httpDeps.Webhooks = webhooks
	streams, endStreams := context.WithCancel(context.WithoutCancel(ctx))
	s.closers = append(s.closers, endStreams)
	httpOpts := []httpapi.Option{
		httpapi.WithErrorHandler(fault("http")), httpapi.WithMetrics(metrics), httpapi.WithStreamsUntil(streams),
		httpapi.WithAccessLog(log), httpapi.WithStreamLimits(cfg.MaxStreams, cfg.MaxStreamsPerRecipient),
	}
	if cfg.AdminUI {
		log.Warn("the admin page is served at /admin/ui/: whoever signs in with an operator token can message and erase this realm's users, so keep /admin off the public internet (docs/security.md)")
		httpOpts = append(httpOpts, httpapi.WithAdminUI())
	}
	handler, err := httpapi.New(httpDeps, httpOpts...)
	if err != nil {
		return fmt.Errorf("build the REST surface: %w", err)
	}
	s.httpLn, err = listenTCP(ctx, cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}
	s.closers = append(s.closers, func() { _ = s.httpLn.Close() })
	s.httpSrv = &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute,
		ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelError)}
	// A live stream never goes idle, so a shutdown ends them as it starts.
	s.httpSrv.RegisterOnShutdown(endStreams)

	// -- gRPC
	principal := auth.FirstPrincipal(auth.MTLSPrincipal)
	if len(cfg.RecipientJWKS) > 0 {
		var popts []auth.ProducerOption
		if cfg.ProducerAud != "" {
			popts = append(popts, auth.WithProducerAudience(cfg.ProducerAud))
		}
		principal = auth.FirstPrincipal(auth.MTLSPrincipal, auth.ProducerTokens(cfg.Bindings, keys, popts...))
	}
	unary, streamIc := auth.RealmInterceptors(cfg.Bindings, principal,
		auth.WithDenied(func(p string) { log.Warn("a producer with no realm binding was refused", "principal", p) }),
		// A balancer's health check is no producer's call and reads no realm.
		auth.WithPublicServices(healthpb.Health_ServiceDesc.ServiceName),
		auth.WithFault(func(err error) { log.Info("a producer's credentials were refused", "reason", err.Error()) }))
	// Counting is outermost, so a call the realm interceptor refuses is counted too. Recovery is next, so a
	// panic in anything below it, the realm interceptor included, is an Internal that is counted.
	countUnary, countStream := grpcserver.MetricsInterceptors(metrics)
	recoverUnary, recoverStream := grpcserver.RecoveryInterceptors(fault("grpc"))
	serverOpts := append(grpcserver.Limits(),
		grpc.ChainUnaryInterceptor(countUnary, recoverUnary, unary), grpc.ChainStreamInterceptor(countStream, recoverStream, streamIc))
	if creds, err := s.grpcCredentials(); err != nil {
		return err
	} else if creds != nil {
		serverOpts = append(serverOpts, grpc.Creds(creds))
	}
	s.grpcSrv = grpc.NewServer(serverOpts...)
	grpcserver.NewRouted(pick, grpcserver.WithErrorHandler(fault("grpc producer"))).Register(s.grpcSrv)
	grpcserver.NewCatalog(catalogPort, adminPort, auth.RealmOf, grpcserver.WithCatalogErrorHandler(fault("grpc catalog"))).Register(s.grpcSrv)
	s.health = health.NewServer() // SERVING until the shutdown turns it
	healthpb.RegisterHealthServer(s.grpcSrv, s.health)
	s.grpcLn, err = listenTCP(ctx, cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.GRPCAddr, err)
	}
	s.closers = append(s.closers, func() { _ = s.grpcLn.Close() })
	return nil
}

func (s *Service) keyOptions() []auth.KeysOption {
	opts := []auth.KeysOption{auth.WithTTL(s.cfg.JWKSTTL), auth.WithMinRefetch(s.cfg.JWKSMinRefetch)}
	if s.cfg.AllowInsecureHTTP {
		opts = append(opts, auth.AllowInsecureHTTP())
	}
	return opts
}

// grpcCredentials is the server's TLS, or nil for a plaintext listener on an internal network. With a
// client CA, a client certificate is required and verified, which is what makes its SAN a principal.
func (s *Service) grpcCredentials() (credentials.TransportCredentials, error) {
	f := s.cfg.GRPCTLS
	if f.Cert == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("the gRPC certificate: %w", err)
	}
	conf := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if f.ClientCA != "" {
		pem, err := os.ReadFile(f.ClientCA)
		if err != nil {
			return nil, fmt.Errorf("the gRPC client CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("the gRPC client CA holds no certificate")
		}
		conf.ClientCAs, conf.ClientAuth = pool, tls.RequireAndVerifyClientCert
	}
	return credentials.NewTLS(conf), nil
}

// catalogTTL is how long a topic's definition and a template's active version are kept (D66): a change made
// through another replica is seen here after it.
const catalogTTL = 10 * time.Second

// surfaceGrace is how long the surfaces get to finish what they are answering; a request is seconds, and a
// client retries elsewhere.
const surfaceGrace = 15 * time.Second

// Run serves and works until ctx ends or a loop fails, then stops gracefully: the surfaces end their live
// streams and finish what they are answering, and the loops finish the pass they are in, their sends
// included, within NOTIFY_SHUTDOWN_GRACE. The first failure of any part ends all of them.
func (s *Service) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		loops    sync.WaitGroup // the workers, which finish their pass after ctx ends
		serving  sync.WaitGroup // the listeners, which return when their server is stopped
		mu       sync.Mutex
		firstErr error
	)
	fail := func(name string, err error) {
		if err == nil || errors.Is(err, context.Canceled) {
			return
		}
		mu.Lock()
		if firstErr == nil {
			firstErr = fmt.Errorf("%s: %w", name, err)
		}
		mu.Unlock()
		cancel()
	}
	for _, l := range s.loops {
		loops.Go(func() { fail(l.name, l.run(ctx)) })
	}
	if s.httpSrv != nil {
		serving.Go(func() {
			if err := s.httpSrv.Serve(s.httpLn); !errors.Is(err, http.ErrServerClosed) {
				fail("http", err)
			}
		})
	}
	if s.grpcSrv != nil {
		serving.Go(func() {
			// A stop can come before Serve has begun, and is as clean a stop as it is for HTTP.
			if err := s.grpcSrv.Serve(s.grpcLn); !errors.Is(err, grpc.ErrServerStopped) {
				fail("grpc", err)
			}
		})
	}
	if s.metricsSrv != nil {
		serving.Go(func() {
			if err := s.metricsSrv.Serve(s.metricsLn); !errors.Is(err, http.ErrServerClosed) {
				fail("metrics", err)
			}
		})
	}

	<-ctx.Done()
	s.stop(context.WithoutCancel(ctx), &loops)
	// The scraper's listener goes last, so the last counts of a shutdown can still be read.
	if s.metricsSrv != nil {
		_ = s.metricsSrv.Close()
	}
	serving.Wait()
	mu.Lock()
	defer mu.Unlock()
	return firstErr
}

// stop shuts the surfaces down at once and side by side, so one cannot spend the other's time, and waits for
// the loops to finish, all within the shutdown grace.
func (s *Service) stop(ctx context.Context, loops *sync.WaitGroup) {
	all, cancelAll := context.WithTimeout(ctx, s.cfg.ShutdownGrace)
	defer cancelAll()
	surfaces, cancelSurfaces := context.WithTimeout(all, surfaceGrace)
	defer cancelSurfaces()
	var stopping sync.WaitGroup
	if s.health != nil {
		s.health.Shutdown() // a balancer stops sending before the connections are refused
	}
	if s.httpSrv != nil {
		stopping.Go(func() {
			if err := s.httpSrv.Shutdown(surfaces); err != nil {
				_ = s.httpSrv.Close()
			}
		})
	}
	if s.grpcSrv != nil {
		stopping.Go(func() {
			done := make(chan struct{})
			go func() { s.grpcSrv.GracefulStop(); close(done) }()
			select {
			case <-done:
			case <-surfaces.Done():
				s.grpcSrv.Stop()
			}
		})
	}
	done := make(chan struct{})
	go func() {
		stopping.Wait()
		loops.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-all.Done():
		s.log.Warn("the shutdown grace ended with work in flight: it is redelivered after its lease", "grace", s.cfg.ShutdownGrace.String())
	}
}

// Close releases what Build opened. It is safe to call twice.
func (s *Service) Close() {
	s.closeOne.Do(func() {
		for i := len(s.closers) - 1; i >= 0; i-- {
			s.closers[i]()
		}
	})
}

// ingest connects the optional JetStream ingest (T052, D23): the stream the producers publish to, a durable
// consumer per realm bound to that realm's subjects, and a loop per realm that turns each message into a
// Notify call of that realm's engine. The realm is the subject's, so a consumer is created with the realm's
// filter and the ingest is handed that realm's engine only (NR-009).
func (s *Service) ingest(ctx context.Context, notifiers map[domain.Realm]ports.Notifier, sink ports.PoisonSink) error {
	nc, err := nats.Connect(s.cfg.NATSURL, nats.Name("notifyd"), nats.MaxReconnects(-1))
	if err != nil {
		return fmt.Errorf("NOTIFY_INGEST_NATS_URL: %w", err)
	}
	s.closers = append(s.closers, nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("JetStream: %w", err)
	}
	const stream = "NOTIFY_INGEST"
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: stream, Subjects: []string{natsingest.SubjectPrefix + ".>"}, Replicas: s.cfg.NATSReplicas,
		Storage: jetstream.FileStorage, Retention: jetstream.LimitsPolicy, MaxAge: 7 * 24 * time.Hour,
	}); err != nil {
		return fmt.Errorf("the ingest stream: %w", err)
	}
	// The dead-letter copies have a stream of their own, so no ingest consumer can be given one, and what an
	// operator has not read is kept as long as a message that was not ingested (a copy is not erasable: it
	// ends with the stream's MaxAge).
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "NOTIFY_DLQ", Subjects: []string{natsingest.DLQPrefix + ".>"}, Replicas: s.cfg.NATSReplicas,
		Storage: jetstream.FileStorage, Retention: jetstream.LimitsPolicy, MaxAge: 7 * 24 * time.Hour,
	}); err != nil {
		return fmt.Errorf("the dead-letter stream: %w", err)
	}
	const maxDeliver = 10
	for realm, notifier := range notifiers {
		consumer, err := js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{
			Durable: "notifyd-" + string(realm), FilterSubject: natsingest.SubjectPrefix + "." + string(realm) + ".*",
			AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: maxDeliver, AckWait: 30 * time.Second,
		})
		if err != nil {
			return fmt.Errorf("the ingest consumer of realm %q: %w", realm, err)
		}
		in := natsingest.New(map[domain.Realm]ports.Notifier{realm: notifier}, sink, js,
			natsingest.WithMaxDeliver(maxDeliver),
			natsingest.WithWorkers(s.cfg.NATSConcurrency),
			natsingest.WithErrorHandler(func(err error) { s.log.Warn("ingest", "realm", string(realm), "event", err.Error()) }))
		s.loops = append(s.loops, namedLoop{"nats ingest " + string(realm), func(ctx context.Context) error { return in.Run(ctx, consumer) }})
	}
	return nil
}

// resendWebhooks builds the decoder of each realm that has a Resend webhook secret, and the routes they are
// served at (T044a). A callback names no realm, so each realm has a route of its own,
// /webhooks/email/resend-<realm>, whose secrets are that realm's and whose suppressions are written under it;
// a service that serves exactly one realm also answers the plain /webhooks/email/resend. A realm with no
// secret has no route, because a route that cannot verify would have to accept or refuse everything.
func (s *Service) resendWebhooks(ctx context.Context, resolver ports.SecretResolver, pg *postgres.All, clock ports.Clock) (map[string]ports.Webhook, error) {
	byRealm := map[domain.Realm][]string{}
	var realms []domain.Realm
	for _, ref := range s.cfg.ResendWebhookSecrets {
		secret, err := resolver.Resolve(ctx, ref.Ref)
		if err != nil {
			return nil, fmt.Errorf("the Resend webhook secret of realm %q: %w", ref.Realm, err)
		}
		if _, seen := byRealm[ref.Realm]; !seen {
			realms = append(realms, ref.Realm)
		}
		byRealm[ref.Realm] = append(byRealm[ref.Realm], strings.TrimSpace(secret))
	}
	if len(realms) == 0 {
		return nil, nil
	}
	hooks := map[string]ports.Webhook{}
	for _, realm := range realms {
		hook, err := email.NewResendWebhook(realm, byRealm[realm], pg.Store, pg.Suppressions, email.WithWebhookClock(clock.Now))
		if err != nil {
			return nil, fmt.Errorf("the Resend webhook of realm %q: %w", realm, err)
		}
		hooks["email/resend-"+string(realm)] = hook
		if len(s.cfg.Bindings.Realms()) == 1 {
			hooks["email/resend"] = hook
		}
	}
	return hooks, nil
}
