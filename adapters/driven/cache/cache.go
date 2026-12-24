// Package cache keeps in memory, for a short while, what the engine reads often and changes rarely (D66): a
// topic's definition, a template's active version. It is a fast path and holds no correctness: what it
// keeps is read again from the store it came from, after at most its TTL.
package cache

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// DefaultMaxEntries is how many answers a cache holds unless told otherwise.
const DefaultMaxEntries = 4096

// TTL holds what was found under a key, for a while and up to a bound. It is safe for concurrent use.
type TTL[K comparable, V any] struct {
	ttl   time.Duration
	max   int
	clock ports.Clock

	mu sync.Mutex
	// generation counts Clear: an answer read before one is not kept after it.
	generation uint64
	m          map[K]entry[V]
}

type entry[V any] struct {
	v       V
	expires time.Time
}

// NewTTL returns an empty TTL whose answers are good for ttl, by clock, and which holds at most max of them.
func NewTTL[K comparable, V any](ttl time.Duration, max int, clock ports.Clock) *TTL[K, V] {
	return &TTL[K, V]{ttl: ttl, max: max, clock: clock, m: map[K]entry[V]{}}
}

// Get returns the answer held under k, or else load's. What load found is kept; that it found nothing, or
// failed, is not, so the next call asks again.
func (c *TTL[K, V]) Get(k K, load func() (V, bool, error)) (V, bool, error) {
	// The age of an answer counts from before it was read, so it is never older than the TTL.
	now := c.clock.Now()
	c.mu.Lock()
	e, held := c.m[k]
	generation := c.generation
	c.mu.Unlock()
	if held && now.Before(e.expires) {
		return e.v, true, nil
	}
	v, found, err := load()
	if err != nil || !found {
		return v, found, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != generation || c.max < 1 {
		return v, true, nil
	}
	if _, held := c.m[k]; !held && len(c.m) >= c.max {
		for any := range c.m { // any one of them: it is read again if it is wanted again
			delete(c.m, any)
			break
		}
	}
	c.m[k] = entry[V]{v: v, expires: now.Add(c.ttl)}
	return v, true, nil
}

// Clear forgets everything, what a load under way is about to answer included.
func (c *TTL[K, V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	clear(c.m)
}

// Len is how many answers are held.
func (c *TTL[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.m)
}

// Topics is a ports.TopicRegistry and ports.TopicWriter that keeps each topic's definition for a TTL. A
// registration made through it is seen by the next Lookup; one made through another process, or past it,
// once the TTL passes. A topic that was not found is asked for again. List is not kept.
type Topics struct {
	registry ports.TopicRegistry
	writer   ports.TopicWriter
	kept     *TTL[topicKey, domain.TopicDef]
}

type topicKey struct {
	realm domain.Realm
	topic domain.Topic
}

var (
	_ ports.TopicRegistry = (*Topics)(nil)
	_ ports.TopicWriter   = (*Topics)(nil)
)

// Option configures a Topics.
type Option func(*options)

type options struct {
	clock ports.Clock
	max   int
}

// WithClock sets the clock an answer's age is judged by; the default is the system's.
func WithClock(c ports.Clock) Option { return func(o *options) { o.clock = c } }

// WithMaxEntries bounds how many topics are held; the default is DefaultMaxEntries.
func WithMaxEntries(n int) Option { return func(o *options) { o.max = n } }

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// NewTopics returns a Topics over registry and writer, keeping each answer for ttl. writer is nil for a
// registry that is not written to, such as one defined in code, and UpsertTopic then fails.
func NewTopics(registry ports.TopicRegistry, writer ports.TopicWriter, ttl time.Duration, opts ...Option) *Topics {
	o := options{clock: systemClock{}, max: DefaultMaxEntries}
	for _, opt := range opts {
		opt(&o)
	}
	return &Topics{registry: registry, writer: writer, kept: NewTTL[topicKey, domain.TopicDef](ttl, o.max, o.clock)}
}

// Lookup implements ports.TopicRegistry.
func (t *Topics) Lookup(ctx context.Context, realm domain.Realm, topic domain.Topic) (domain.TopicDef, bool, error) {
	def, found, err := t.kept.Get(topicKey{realm, topic}, func() (domain.TopicDef, bool, error) {
		return t.registry.Lookup(ctx, realm, topic)
	})
	// The reader's own copy: what it does to the lists must not reach the next one.
	def.DefaultChannels, def.Fallback = slices.Clone(def.DefaultChannels), slices.Clone(def.Fallback)
	return def, found, err
}

// List implements ports.TopicRegistry.
func (t *Topics) List(ctx context.Context, realm domain.Realm) ([]domain.Topic, error) {
	return t.registry.List(ctx, realm)
}

// UpsertTopic implements ports.TopicWriter.
func (t *Topics) UpsertTopic(ctx context.Context, realm domain.Realm, topic domain.Topic, def domain.TopicDef) error {
	if t.writer == nil {
		return errors.New("cache: this topic registry is not written to")
	}
	// Forgotten whatever the writer says: a write that failed may still have happened.
	defer t.kept.Clear()
	return t.writer.UpsertTopic(ctx, realm, topic, def)
}
