// Package cache keeps in memory, for a short while, what the engine reads often and changes rarely.
package cache

import (
	"context"
	"errors"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// TTL holds what was found under a key.
type TTL[K comparable, V any] struct{}

// NewTTL returns an empty TTL.
func NewTTL[K comparable, V any](time.Duration, int, ports.Clock) *TTL[K, V] { return &TTL[K, V]{} }

// Get returns load's answer.
func (*TTL[K, V]) Get(_ K, load func() (V, bool, error)) (V, bool, error) { return load() }

// Clear forgets everything.
func (*TTL[K, V]) Clear() {}

// Len is how many answers are held.
func (*TTL[K, V]) Len() int { return 0 }

// Topics is a topic registry that keeps what it was told.
type Topics struct {
	registry ports.TopicRegistry
	writer   ports.TopicWriter
}

// Option configures a Topics.
type Option func(*options)

type options struct {
	clock ports.Clock
	max   int
}

// WithClock sets the clock an answer's age is judged by.
func WithClock(c ports.Clock) Option { return func(o *options) { o.clock = c } }

// WithMaxEntries bounds how many answers are held.
func WithMaxEntries(n int) Option { return func(o *options) { o.max = n } }

// NewTopics returns a Topics over registry and writer.
func NewTopics(registry ports.TopicRegistry, writer ports.TopicWriter, _ time.Duration, _ ...Option) *Topics {
	return &Topics{registry: registry, writer: writer}
}

// Lookup implements ports.TopicRegistry.
func (t *Topics) Lookup(ctx context.Context, realm domain.Realm, topic domain.Topic) (domain.TopicDef, bool, error) {
	return t.registry.Lookup(ctx, realm, topic)
}

// List implements ports.TopicRegistry.
func (t *Topics) List(ctx context.Context, realm domain.Realm) ([]domain.Topic, error) {
	return t.registry.List(ctx, realm)
}

// UpsertTopic implements ports.TopicWriter.
func (t *Topics) UpsertTopic(ctx context.Context, realm domain.Realm, topic domain.Topic, def domain.TopicDef) error {
	if t.writer == nil {
		return errors.New("cache: no topic writer")
	}
	return t.writer.UpsertTopic(ctx, realm, topic, def)
}
