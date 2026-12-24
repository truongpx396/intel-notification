package main

import (
	"errors"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"
)

// T049a. The service refuses to start on a configuration that cannot work, with the whole list of what is
// wrong, and reads the one the compose stack and docs/configuration.md describe.

func env(kv map[string]string) func(string) string { return func(k string) string { return kv[k] } }

func good() map[string]string {
	return map[string]string{
		"NOTIFY_PG_DSN":         "postgres://notify_owner@db/notify",
		"NOTIFY_REDIS_URL":      "redis://redis:6379/0",
		"NOTIFY_REALM_BINDINGS": "local-producer=local",
		"NOTIFY_RECIPIENT_JWKS": "local=http://host:8099/jwks.json",
	}
}

func TestLoadConfigReadsTheServicesEnvironment(t *testing.T) {
	t.Parallel()
	kv := good()
	kv["NOTIFY_SHARDS"] = "8"
	kv["NOTIFY_CLAIM_LEASE"] = "2m"
	kv["NOTIFY_IDEMPOTENCY_WINDOW"] = "48h"
	kv["NOTIFY_OPERATOR_TOKENS"] = "env:NOTIFY_OPERATOR_TOKEN"
	kv["NOTIFY_UNSUBSCRIBE_KEYS"] = "k1=env:KEY1, k0=file:/run/secrets/old"
	kv["NOTIFY_ROLE"] = "Worker"
	kv["NOTIFY_PROVIDER_REFRESH"] = "30s"
	kv["NOTIFY_PUBLIC_URL"] = "https://notify.example.test/"
	c, err := LoadConfig(env(kv))
	if err != nil {
		t.Fatal(err)
	}
	if c.Engine.Shards != 8 || c.Engine.ClaimLease != 2*time.Minute || c.Engine.IdempotencyWindow != 48*time.Hour || c.Engine.StoreDSN == "" || c.Engine.RedisURL == "" {
		t.Errorf("engine = %+v, want the environment's settings", c.Engine)
	}
	if c.Role != "worker" || c.ProviderRefresh != 30*time.Second || c.HTTPAddr != ":8080" || c.GRPCAddr != ":9090" {
		t.Errorf("role %q, refresh %v, http %q, grpc %q", c.Role, c.ProviderRefresh, c.HTTPAddr, c.GRPCAddr)
	}
	if c.PublicURL != "https://notify.example.test" {
		t.Errorf("PublicURL = %q, want the trailing slash trimmed", c.PublicURL)
	}
	if realm, ok := c.Bindings.RealmOf("local-producer"); !ok || realm != "local" {
		t.Errorf("binding of local-producer = %q, %v", realm, ok)
	}
	if len(c.OperatorTokens) != 1 || c.OperatorTokens[0].Realm != "local" || c.OperatorTokens[0].Ref != "env:NOTIFY_OPERATOR_TOKEN" {
		t.Errorf("operator tokens = %+v: a bare reference administers the one realm there is", c.OperatorTokens)
	}
	if len(c.UnsubscribeKeys) != 2 || c.UnsubscribeKeys[0].ID != "k1" || c.UnsubscribeKeys[1].ID != "k0" {
		t.Errorf("unsubscribe keys = %+v, want them in order: the first signs", c.UnsubscribeKeys)
	}
	if c.Engine.Realm != "local" {
		t.Errorf("engine realm = %q: the shared components want a valid realm, and there is one", c.Engine.Realm)
	}
}

func TestLoadConfigNamesEveryProblemAtOnce(t *testing.T) {
	t.Parallel()
	_, err := LoadConfig(env(map[string]string{
		"NOTIFY_SHARDS": "many", "NOTIFY_CLAIM_LEASE": "soon", "NOTIFY_ROLE": "boss",
		"NOTIFY_REALM_BINDINGS": "p=Not_A_Realm", "NOTIFY_OPERATOR_TOKENS": "re_live_pasted_key",
		"NOTIFY_UNSUBSCRIBE_KEYS": "nonsense", "NOTIFY_GRPC_TLS_CERT": "/c.pem",
	}))
	var ce *ConfigError
	if !errors.As(err, &ce) {
		t.Fatalf("err = %v, want a *ConfigError", err)
	}
	all := strings.Join(ce.Problems, "\n")
	for _, want := range []string{"NOTIFY_SHARDS", "NOTIFY_CLAIM_LEASE", "NOTIFY_ROLE", "NOTIFY_REALM_BINDINGS", "NOTIFY_OPERATOR_TOKENS", "NOTIFY_UNSUBSCRIBE_KEYS", "NOTIFY_GRPC_TLS_CERT", "NOTIFY_PG_DSN", "NOTIFY_REDIS_URL"} {
		if !strings.Contains(all, want) {
			t.Errorf("no problem names %s:\n%s", want, all)
		}
	}
	if strings.Contains(all, "re_live_pasted_key") {
		t.Errorf("a problem repeats the value pasted where a reference belongs:\n%s", all)
	}
}

func TestLoadConfigRefusesWhatCouldNotAuthenticateAProducer(t *testing.T) {
	t.Parallel()
	kv := good()
	kv["NOTIFY_REALM_BINDINGS"] = "a=alpha,b=beta"
	kv["NOTIFY_RECIPIENT_JWKS"] = "alpha=https://h/jwks.json"
	if _, err := LoadConfig(env(kv)); err == nil || !strings.Contains(err.Error(), `"beta"`) {
		t.Fatalf("err = %v, want it to name beta: its producers have neither a JWKS nor mTLS", err)
	}
	kv["NOTIFY_GRPC_TLS_CERT"], kv["NOTIFY_GRPC_TLS_KEY"], kv["NOTIFY_GRPC_TLS_CLIENT_CA"] = "/c", "/k", "/ca"
	if _, err := LoadConfig(env(kv)); err != nil {
		t.Fatalf("with mTLS configured: %v, want it accepted: client certificates authenticate beta's producers", err)
	}
}

func TestLoadConfigNeedsAtLeastOneBinding(t *testing.T) {
	t.Parallel()
	kv := good()
	delete(kv, "NOTIFY_REALM_BINDINGS")
	if _, err := LoadConfig(env(kv)); err == nil || !strings.Contains(err.Error(), "NOTIFY_REALM_BINDINGS") {
		t.Fatalf("err = %v, want it to say a service with no bindings can be called by no one", err)
	}
}

func TestOperatorTokensSaySWhichRealmWhenSeveralAreServed(t *testing.T) {
	t.Parallel()
	kv := good()
	kv["NOTIFY_REALM_BINDINGS"] = "a=alpha,b=beta"
	kv["NOTIFY_RECIPIENT_JWKS"] = "alpha=https://h/a,beta=https://h/b"
	kv["NOTIFY_OPERATOR_TOKENS"] = "env:BARE"
	if _, err := LoadConfig(env(kv)); err == nil || !strings.Contains(err.Error(), "NOTIFY_OPERATOR_TOKENS") {
		t.Fatalf("err = %v, want a bare token refused when two realms are served", err)
	}
	kv["NOTIFY_OPERATOR_TOKENS"] = "alpha=env:A_TOKEN,beta=file:/run/secrets/b"
	c, err := LoadConfig(env(kv))
	if err != nil || len(c.OperatorTokens) != 2 || c.OperatorTokens[1].Realm != "beta" {
		t.Fatalf("operator tokens = %+v, %v, want one per realm, so an operator of one product never holds the other's", c.OperatorTokens, err)
	}
}

func TestEngineProblemsAreNamedByTheEnginesOwnRules(t *testing.T) {
	t.Parallel()
	kv := good()
	kv["NOTIFY_IDEMPOTENCY_WINDOW"] = "1h"
	_, err := LoadConfig(env(kv))
	if err == nil || !strings.Contains(err.Error(), "IdempotencyWindow") {
		t.Fatalf("err = %v, want the engine's own rule: the window is at least 24h", err)
	}
}

// R-05: a refresh interval that is not positive would panic the ticker at start-up, so it is refused here.
func TestAProviderRefreshThatIsNotPositiveIsRefused(t *testing.T) {
	t.Parallel()
	for name, v := range map[string]string{"zero": "0s", "negative": "-1m"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := good()
			kv["NOTIFY_PROVIDER_REFRESH"] = v
			if _, err := LoadConfig(env(kv)); err == nil || !strings.Contains(err.Error(), "NOTIFY_PROVIDER_REFRESH") {
				t.Fatalf("%s: err = %v, want NOTIFY_PROVIDER_REFRESH refused", v, err)
			}
		})
	}
}

func TestTheKeyCacheIsConfigurable(t *testing.T) {
	t.Parallel()
	c, err := LoadConfig(env(good()))
	if err != nil || c.JWKSTTL != 10*time.Minute || c.JWKSMinRefetch != time.Minute {
		t.Fatalf("defaults = %v, %v, %v, want ten minutes and a minute", c.JWKSTTL, c.JWKSMinRefetch, err)
	}
	kv := good()
	kv["NOTIFY_JWKS_TTL"], kv["NOTIFY_JWKS_MIN_REFETCH"] = "30s", "1s"
	if c, err = LoadConfig(env(kv)); err != nil || c.JWKSTTL != 30*time.Second || c.JWKSMinRefetch != time.Second {
		t.Fatalf("configured = %v, %v, %v", c.JWKSTTL, c.JWKSMinRefetch, err)
	}
	kv["NOTIFY_JWKS_MIN_REFETCH"] = "0s"
	if _, err = LoadConfig(env(kv)); err == nil {
		t.Fatal("a zero refetch interval was accepted: it would refetch on every unknown key")
	}
}

// T044a. A provider's webhook secret is a credential, so the service holds a reference to it and never the
// secret; and a callback names no realm, so each reference is the realm's it is given for.
func TestResendWebhookSecretsAreReferencesPerRealm(t *testing.T) {
	t.Parallel()
	kv := good()
	kv["NOTIFY_RESEND_WEBHOOK_SECRETS"] = "env:RESEND_WEBHOOK"
	c, err := LoadConfig(env(kv))
	if err != nil || len(c.ResendWebhookSecrets) != 1 || c.ResendWebhookSecrets[0] != (RealmRef{Realm: "local", Ref: "env:RESEND_WEBHOOK"}) {
		t.Fatalf("secrets = %+v, %v: a bare reference is the one realm there is's", c.ResendWebhookSecrets, err)
	}
	kv["NOTIFY_RESEND_WEBHOOK_SECRETS"] = "local=env:OLD,local=env:NEW"
	if c, err = LoadConfig(env(kv)); err != nil || len(c.ResendWebhookSecrets) != 2 {
		t.Fatalf("secrets = %+v, %v, want both: a secret is rotated by overlap", c.ResendWebhookSecrets, err)
	}
	if c, err = LoadConfig(env(good())); err != nil || len(c.ResendWebhookSecrets) != 0 {
		t.Fatalf("secrets = %+v, %v, want none when none is set: the route is then not served", c.ResendWebhookSecrets, err)
	}
}

func TestResendWebhookSecretsAreRefusedWhenTheyWouldBeWrong(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct{ value, bindings, why string }{
		"a bare reference with two realms": {"env:BARE", "a=alpha,b=beta", "which realm is it for"},
		"a realm nobody serves":            {"gamma=env:X", "a=alpha,b=beta", "a webhook for a realm with no engine"},
		"a secret pasted as the reference": {"whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "", "the secret itself where its reference belongs"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := good()
			if c.bindings != "" {
				kv["NOTIFY_REALM_BINDINGS"] = c.bindings
				kv["NOTIFY_RECIPIENT_JWKS"] = "alpha=https://h/a,beta=https://h/b"
				kv["NOTIFY_OPERATOR_TOKENS"] = "alpha=env:A,beta=env:B"
			}
			kv["NOTIFY_RESEND_WEBHOOK_SECRETS"] = c.value
			_, err := LoadConfig(env(kv))
			if err == nil || !strings.Contains(err.Error(), "NOTIFY_RESEND_WEBHOOK_SECRETS") {
				t.Fatalf("err = %v, want one that names NOTIFY_RESEND_WEBHOOK_SECRETS: %s", err, c.why)
			}
			if strings.Contains(err.Error(), "MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw") {
				t.Fatalf("err = %v repeats the secret", err)
			}
		})
	}
}

// R-02: /metrics is served on a listener of its own, :9100 unless it is set or turned off.
func TestTheMetricsListenerIsConfigurable(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ set, want string }{
		"unset is the default": {"", ":9100"},
		"an address":           {"127.0.0.1:9191", "127.0.0.1:9191"},
		"off":                  {"off", ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := good()
			kv["NOTIFY_METRICS_ADDR"] = tc.set
			c, err := LoadConfig(env(kv))
			if err != nil || c.MetricsAddr != tc.want {
				t.Fatalf("MetricsAddr = %q, %v, want %q", c.MetricsAddr, err, tc.want)
			}
		})
	}
}

// R-03: the shutdown grace defaults to the lease, which every send finishes within, and is positive.
func TestTheShutdownGraceDefaultsToTheLease(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		set  map[string]string
		want time.Duration
		bad  bool
	}{
		"unset":           {nil, 5 * time.Minute, false},
		"follows a lease": {map[string]string{"NOTIFY_CLAIM_LEASE": "2m"}, 2 * time.Minute, false},
		"set":             {map[string]string{"NOTIFY_SHUTDOWN_GRACE": "20s"}, 20 * time.Second, false},
		"zero is refused": {map[string]string{"NOTIFY_SHUTDOWN_GRACE": "0s"}, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := good()
			maps.Copy(kv, tc.set)
			c, err := LoadConfig(env(kv))
			if tc.bad {
				if err == nil || !strings.Contains(err.Error(), "NOTIFY_SHUTDOWN_GRACE") {
					t.Fatalf("err = %v, want NOTIFY_SHUTDOWN_GRACE refused", err)
				}
				return
			}
			if err != nil || c.ShutdownGrace != tc.want {
				t.Fatalf("ShutdownGrace = %v, %v, want %v", c.ShutdownGrace, err, tc.want)
			}
		})
	}
}

// R-09: the live streams a process holds are bounded, in all and for one recipient.
func TestTheStreamLimitsAreConfigurable(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		set              map[string]string
		total, perPerson int
		refused          string
	}{
		"unset is the default":                 {nil, 10_000, 5, ""},
		"set":                                  {map[string]string{"NOTIFY_MAX_STREAMS": "50", "NOTIFY_MAX_STREAMS_PER_RECIPIENT": "2"}, 50, 2, ""},
		"no streams at all is not a limit":     {map[string]string{"NOTIFY_MAX_STREAMS": "0"}, 0, 0, "NOTIFY_MAX_STREAMS"},
		"a recipient's limit must be positive": {map[string]string{"NOTIFY_MAX_STREAMS_PER_RECIPIENT": "-1"}, 0, 0, "NOTIFY_MAX_STREAMS_PER_RECIPIENT"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := good()
			maps.Copy(kv, tc.set)
			c, err := LoadConfig(env(kv))
			if tc.refused != "" {
				if err == nil || !strings.Contains(err.Error(), tc.refused+":") {
					t.Fatalf("err = %v, want %s refused", err, tc.refused)
				}
				return
			}
			if err != nil || c.MaxStreams != tc.total || c.MaxStreamsPerRecipient != tc.perPerson {
				t.Fatalf("limits = %d, %d, %v, want %d, %d", c.MaxStreams, c.MaxStreamsPerRecipient, err, tc.total, tc.perPerson)
			}
		})
	}
}

// R-16: how many messages of the ingest a process handles at once.
func TestTheIngestConcurrencyIsConfigurable(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		set     string
		want    int
		refused bool
	}{
		"unset is the default":   {"", 8, false},
		"set":                    {"32", 32, false},
		"none at all is refused": {"0", 0, true},
		"a word is refused":      {"many", 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := good()
			if tc.set != "" {
				kv["NOTIFY_INGEST_CONCURRENCY"] = tc.set
			}
			c, err := LoadConfig(env(kv))
			if tc.refused {
				if err == nil || !strings.Contains(err.Error(), "NOTIFY_INGEST_CONCURRENCY:") {
					t.Fatalf("err = %v, want NOTIFY_INGEST_CONCURRENCY refused", err)
				}
				return
			}
			if err != nil || c.NATSConcurrency != tc.want {
				t.Fatalf("concurrency = %d, %v, want %d", c.NATSConcurrency, err, tc.want)
			}
		})
	}
}

// R-18. The owner's address is optional: without it the one role does everything, as before.
func TestTheOwnerDSNIsOptional(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ set, want string }{
		"unset": {"", ""},
		"set":   {" postgres://notify_owner@db/notify ", "postgres://notify_owner@db/notify"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := good()
			kv["NOTIFY_PG_OWNER_DSN"] = tc.set
			cfg, err := LoadConfig(env(kv))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.OwnerDSN != tc.want {
				t.Errorf("OwnerDSN = %q, want %q", cfg.OwnerDSN, tc.want)
			}
		})
	}
}

// R-32: NOTIFY_LOG_LEVEL is read, info without it, and anything that is not a level is refused with the rest.
func TestTheLogLevelIsConfigurable(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		set  string
		want slog.Level
		bad  bool
	}{
		"unset":       {"", slog.LevelInfo, false},
		"debug":       {"debug", slog.LevelDebug, false},
		"warn":        {"Warn", slog.LevelWarn, false},
		"error":       {"error", slog.LevelError, false},
		"not a level": {"loud", slog.LevelInfo, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := good()
			kv["NOTIFY_LOG_LEVEL"] = tc.set
			c, err := LoadConfig(env(kv))
			switch {
			case tc.bad && (err == nil || !strings.Contains(err.Error(), "NOTIFY_LOG_LEVEL")):
				t.Fatalf("err = %v, want NOTIFY_LOG_LEVEL refused", err)
			case !tc.bad && (err != nil || c.LogLevel != tc.want):
				t.Fatalf("LogLevel = %v, %v, want %v", c.LogLevel, err, tc.want)
			}
		})
	}
}

func TestTheAdminPageIsOffUnlessAskedForAndNeedsAnOperator(t *testing.T) {
	t.Parallel()
	// An operator token alone does not turn it on: the page is asked for by name.
	operated := good()
	operated["NOTIFY_OPERATOR_TOKENS"] = "env:T"
	off, err := LoadConfig(env(operated))
	if err != nil || off.AdminUI {
		t.Fatalf("AdminUI = %v, %v: want it off unless asked for", off.AdminUI, err)
	}
	kv := good()
	kv["NOTIFY_ADMIN_UI"] = "true"
	if _, err := LoadConfig(env(kv)); err == nil || !strings.Contains(err.Error(), "NOTIFY_ADMIN_UI") {
		t.Errorf("an admin page nobody can sign in to: err = %v, want it refused by name", err)
	}
	kv["NOTIFY_OPERATOR_TOKENS"] = "env:T"
	on, err := LoadConfig(env(kv))
	if err != nil || !on.AdminUI {
		t.Errorf("AdminUI = %v, %v: want it on", on.AdminUI, err)
	}
}
