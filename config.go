// Package notify is the module's root. It holds the one configuration surface of
// the engine; the use-cases, ports and adapters live in the packages beneath it.
package notify

import (
	"fmt"
	"strings"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// Config is the entire configuration surface of the engine (D1, D21). The core
// reads no environment variable and no global setting; adapters dial what they
// are given. A zero value means "use the default", so a field is overridden by
// setting it, and Validate judges the effective configuration — the one the
// engine will run with — not the literal struct.
//
// Realm, StoreDSN and RedisURL have no default: a wrong-but-plausible one would
// silently merge two products' key spaces or point at someone else's database.
type Config struct {
	// Realm is required in library mode and must match ^[a-z0-9][a-z0-9-]{0,62}$.
	// Service mode takes realms from its producer bindings instead (D31).
	Realm domain.Realm

	StoreDSN string // PostgreSQL
	RedisURL string // pre-check, live stream, quota counters

	Shards     int           // 16. Changeable online (D11)
	ClaimLease time.Duration // 5m. A send is bounded to the lease less a fifth, at most 30s less (D59)
	ClaimBatch int           // 100
	// DispatchConcurrency is ClaimBatch: how many deliveries a worker process handles at once. Each uses a
	// database connection for moments, so the pool in StoreDSN (pool_max_conns) need not be this large.
	DispatchConcurrency int
	PollInterval        time.Duration // 500ms: the idle ceiling on claim latency (D22)
	ListenNotify        bool          // false. Transactional NOTIFY wakeups; see D22 before enabling

	MaxAttempts    int           // 5
	BackoffBase    time.Duration // 10s
	BackoffCeiling time.Duration // 1h

	IdempotencyWindow time.Duration // 7d; at least 24h (D21)
	PreCheckTTL       time.Duration // 24h; at most IdempotencyWindow (D18)

	RetentionWindow      time.Duration // 90d: inbox partitions, read and unread (D33)
	DeliveryLogRetention time.Duration // 30d
	DeadLetterRetention  time.Duration // 30d

	DigestMax           int    // 100
	UnreadCap           int    // 99
	DefaultLocale       string // "en"
	MaxInlineRecipients int    // 1000
}

// ConfigProblem is one rule a configuration breaks, named by the field at fault.
type ConfigProblem struct {
	Field   string
	Message string
}

// ConfigError is every problem Validate found, so a misconfigured deployment
// fails at startup with the complete list rather than one rule per restart.
type ConfigError struct {
	Problems []ConfigProblem
}

// Error implements error.
func (e *ConfigError) Error() string {
	var b strings.Builder
	b.WriteString("invalid configuration:")
	for _, p := range e.Problems {
		b.WriteString("\n  ")
		b.WriteString(p.Field)
		b.WriteString(": ")
		b.WriteString(p.Message)
	}
	return b.String()
}

// minIdempotencyWindow is the shortest window a key can guard replays for. A
// producer's retries and a bus's redeliveries outlive anything shorter, and the
// industry norm is the same (D21).
const minIdempotencyWindow = 24 * time.Hour

// minInboxRetention is the shortest the inbox is kept. Partitions are months, and a window shorter
// than one is far more often a unit mistaken (90h for 90 days) than a wish (D67).
const minInboxRetention = 30 * 24 * time.Hour

// WithDefaults returns a copy of c with every unset field given its default.
// The receiver is not changed: Config holds no slice, map or pointer, so the
// copy shares nothing with it.
func (c Config) WithDefaults() Config {
	c.Shards = orDefault(c.Shards, 16)
	c.ClaimLease = orDefault(c.ClaimLease, 5*time.Minute)
	c.ClaimBatch = orDefault(c.ClaimBatch, 100)
	c.DispatchConcurrency = orDefault(c.DispatchConcurrency, c.ClaimBatch)
	c.PollInterval = orDefault(c.PollInterval, 500*time.Millisecond)
	c.MaxAttempts = orDefault(c.MaxAttempts, 5)
	c.BackoffBase = orDefault(c.BackoffBase, 10*time.Second)
	c.BackoffCeiling = orDefault(c.BackoffCeiling, time.Hour)
	c.IdempotencyWindow = orDefault(c.IdempotencyWindow, 7*24*time.Hour)
	c.PreCheckTTL = orDefault(c.PreCheckTTL, 24*time.Hour)
	c.RetentionWindow = orDefault(c.RetentionWindow, 90*24*time.Hour)
	c.DeliveryLogRetention = orDefault(c.DeliveryLogRetention, 30*24*time.Hour)
	c.DeadLetterRetention = orDefault(c.DeadLetterRetention, 30*24*time.Hour)
	c.DigestMax = orDefault(c.DigestMax, 100)
	c.UnreadCap = orDefault(c.UnreadCap, 99)
	c.DefaultLocale = orDefault(c.DefaultLocale, "en")
	c.MaxInlineRecipients = orDefault(c.MaxInlineRecipients, 1000)
	return c
}

// orDefault returns v, or def when v is the zero value.
func orDefault[T comparable](v, def T) T {
	var zero T
	if v == zero {
		return def
	}
	return v
}

// Validate checks the effective configuration — c with its defaults applied to a
// copy — and reports every problem at once, as a *ConfigError. Judging the
// effective config matters for the rules that compare two fields: a BackoffBase
// of two hours is wrong against the default one-hour ceiling although the
// ceiling was never set.
func (c Config) Validate() error {
	e := c.WithDefaults()
	var ce ConfigError
	add := func(field, format string, args ...any) {
		ce.Problems = append(ce.Problems, ConfigProblem{Field: field, Message: fmt.Sprintf(format, args...)})
	}

	if err := e.Realm.Validate(); err != nil {
		add("Realm", "%v", err)
	}
	if e.StoreDSN == "" {
		add("StoreDSN", "is required")
	}
	if e.RedisURL == "" {
		add("RedisURL", "is required")
	}

	for _, n := range []struct {
		field string
		value int
	}{
		{"Shards", e.Shards},
		{"ClaimBatch", e.ClaimBatch},
		{"DispatchConcurrency", e.DispatchConcurrency},
		{"MaxAttempts", e.MaxAttempts},
		{"DigestMax", e.DigestMax},
		{"UnreadCap", e.UnreadCap},
		{"MaxInlineRecipients", e.MaxInlineRecipients},
	} {
		if n.value < 1 {
			add(n.field, "must be at least 1, got %d", n.value)
		}
	}

	if e.Shards > domain.MaxShards {
		add("Shards", "must be at most %d, got %d", domain.MaxShards, e.Shards)
	}

	// IdempotencyWindow is not here: its own floor covers it.
	for _, d := range []struct {
		field string
		value time.Duration
	}{
		{"ClaimLease", e.ClaimLease},
		{"PollInterval", e.PollInterval},
		{"BackoffBase", e.BackoffBase},
		{"BackoffCeiling", e.BackoffCeiling},
		{"PreCheckTTL", e.PreCheckTTL},
		{"RetentionWindow", e.RetentionWindow},
		{"DeliveryLogRetention", e.DeliveryLogRetention},
		{"DeadLetterRetention", e.DeadLetterRetention},
	} {
		if d.value <= 0 {
			add(d.field, "must be positive, got %s", d.value)
		}
	}

	if e.BackoffCeiling < e.BackoffBase {
		add("BackoffCeiling", "%s is below BackoffBase %s, so the first retry interval would exceed its own cap",
			e.BackoffCeiling, e.BackoffBase)
	}
	if e.IdempotencyWindow < minIdempotencyWindow {
		add("IdempotencyWindow", "must be at least %s, got %s", minIdempotencyWindow, e.IdempotencyWindow)
	} else if e.BackoffCeiling > e.IdempotencyWindow {
		add("BackoffCeiling", "%s is over IdempotencyWindow %s, so a retry could come after its key stopped guarding it",
			e.BackoffCeiling, e.IdempotencyWindow)
	}

	// The retention job retires every partition that is wholly older than its window (D67), so a
	// window that is too short deletes. A value that is not positive was reported above.
	for _, w := range []struct {
		field string
		value time.Duration
		floor time.Duration
		why   string
	}{
		{"RetentionWindow", e.RetentionWindow, max(minInboxRetention, e.IdempotencyWindow),
			"the inbox keeps a month, and whatever a key still guards"},
		{"DeliveryLogRetention", e.DeliveryLogRetention, e.IdempotencyWindow, "Status answers for whatever a key still guards"},
		{"DeadLetterRetention", e.DeadLetterRetention, e.IdempotencyWindow, "a failure is kept while its key guards it"},
	} {
		if w.value > 0 && w.value < w.floor {
			add(w.field, "must be at least %s, got %s: %s", w.floor, w.value, w.why)
		}
	}
	if e.PreCheckTTL > e.IdempotencyWindow {
		add("PreCheckTTL", "%s outlives IdempotencyWindow %s, so the pre-check could drop a notification the guard would accept",
			e.PreCheckTTL, e.IdempotencyWindow)
	}

	if len(ce.Problems) > 0 {
		return &ce
	}
	return nil
}
