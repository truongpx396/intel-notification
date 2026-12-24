package cache_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driven/cache"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

// R-19: what a topic is, is asked once in a while and not once per notification, read and send.

const (
	realm domain.Realm = "alpha"
	ttl                = 10 * time.Second
)

var def = domain.TopicDef{DefaultChannels: []domain.ChannelKind{"email"}, DefaultPriority: domain.PriorityInfo}

// counting is a registry that counts what it is asked, and answers with what it holds when asked.
type counting struct {
	*notifytest.Topics
	mu    sync.Mutex
	asked int
	err   error
	// hold, when set, is received from after the answer is read and before it is given.
	hold chan struct{}
	read chan struct{}
}

func (c *counting) Lookup(ctx context.Context, r domain.Realm, topic domain.Topic) (domain.TopicDef, bool, error) {
	c.mu.Lock()
	c.asked++
	err, hold, read := c.err, c.hold, c.read
	c.mu.Unlock()
	if err != nil {
		return domain.TopicDef{}, false, err
	}
	d, ok, lerr := c.Topics.Lookup(ctx, r, topic)
	if hold != nil {
		read <- struct{}{}
		<-hold
	}
	return d, ok, lerr
}

func (c *counting) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.asked
}

func newTopics(t *testing.T, opts ...cache.Option) (*cache.Topics, *counting, *notifytest.Clock) {
	t.Helper()
	inner := &counting{Topics: notifytest.NewTopics()}
	clock := notifytest.NewClock(time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC))
	return cache.NewTopics(inner, inner.Topics, ttl, append([]cache.Option{cache.WithClock(clock)}, opts...)...), inner, clock
}

func lookup(t *testing.T, c *cache.Topics, topic domain.Topic) (domain.TopicDef, bool) {
	t.Helper()
	d, ok, err := c.Lookup(t.Context(), realm, topic)
	if err != nil {
		t.Fatalf("Lookup(%s): %v", topic, err)
	}
	return d, ok
}

// The cache is a registry and a writer, and keeps every promise of the pair.
func TestTheTopicCacheRunsTheRegistryContract(t *testing.T) {
	t.Parallel()
	notifytest.TopicRegistryContract(t, func(t *testing.T) notifytest.TopicsWorld {
		t.Helper()
		c, _, _ := newTopics(t)
		return notifytest.TopicsWorld{Registry: c, Writer: c}
	})
}

func TestATopicIsAskedOnceUntilItsTTLPasses(t *testing.T) {
	t.Parallel()
	c, inner, clock := newTopics(t)
	inner.Register(realm, "t", def)
	for range 3 {
		if _, ok := lookup(t, c, "t"); !ok {
			t.Fatal("not found")
		}
	}
	clock.Advance(ttl - time.Nanosecond)
	lookup(t, c, "t")
	if got := inner.count(); got != 1 {
		t.Fatalf("asked %d times within the TTL, want once", got)
	}
	clock.Advance(time.Nanosecond)
	lookup(t, c, "t")
	if got := inner.count(); got != 2 {
		t.Fatalf("asked %d times once the TTL passed, want twice", got)
	}
}

// A change made through the cache is seen by the next read: the TTL is for changes made elsewhere.
func TestAnUpsertThroughTheCacheIsSeenAtOnce(t *testing.T) {
	t.Parallel()
	c, inner, _ := newTopics(t)
	inner.Register(realm, "t", def)
	lookup(t, c, "t")
	essential := def
	essential.Essential = true
	if err := c.UpsertTopic(t.Context(), realm, "t", essential); err != nil {
		t.Fatal(err)
	}
	if d, _ := lookup(t, c, "t"); !d.Essential {
		t.Fatalf("after the upsert the cache still says %+v", d)
	}
}

// A topic that is not there, or could not be read, is asked for again: a producer that registers on another
// replica and sends on this one is not refused for a TTL.
func TestNothingFoundIsNotKept(t *testing.T) {
	t.Parallel()
	c, inner, _ := newTopics(t)
	lookup(t, c, "later")
	inner.Register(realm, "later", def)
	if _, ok := lookup(t, c, "later"); !ok {
		t.Fatal("a topic registered since it was asked for is not found")
	}
	broken := errors.New("test: the store is down")
	inner.mu.Lock()
	inner.err = broken
	inner.mu.Unlock()
	if _, _, err := c.Lookup(t.Context(), realm, "other"); !errors.Is(err, broken) {
		t.Fatalf("Lookup = %v, want the registry's own error", err)
	}
	inner.mu.Lock()
	inner.err = nil
	inner.mu.Unlock()
	inner.Register(realm, "other", def)
	if _, ok := lookup(t, c, "other"); !ok {
		t.Fatal("an error was kept")
	}
}

// What a reader does to the channels it was given is the reader's alone.
func TestWhatAReaderChangesStaysTheReaders(t *testing.T) {
	t.Parallel()
	c, inner, _ := newTopics(t)
	inner.Register(realm, "t", domain.TopicDef{DefaultChannels: []domain.ChannelKind{"email"}, Fallback: []domain.ChannelKind{"sms"}, DefaultPriority: domain.PriorityInfo})
	for range 2 {
		d, _ := lookup(t, c, "t")
		if !slices.Equal(d.DefaultChannels, []domain.ChannelKind{"email"}) || !slices.Equal(d.Fallback, []domain.ChannelKind{"sms"}) {
			t.Fatalf("got %+v", d)
		}
		d.DefaultChannels[0], d.Fallback[0] = "x", "y"
	}
}

// A read that was under way while the topic changed is not kept: it read what was there before.
func TestAReadUnderWayDuringAnUpsertIsNotKept(t *testing.T) {
	t.Parallel()
	c, inner, _ := newTopics(t)
	inner.Register(realm, "t", def)
	hold, read := make(chan struct{}), make(chan struct{})
	inner.mu.Lock()
	inner.hold, inner.read = hold, read
	inner.mu.Unlock()
	done := make(chan domain.TopicDef, 1)
	go func() {
		d, _, err := c.Lookup(context.Background(), realm, "t")
		if err != nil {
			t.Error(err)
		}
		done <- d
	}()
	wait(t, read)
	inner.mu.Lock()
	inner.hold, inner.read = nil, nil
	inner.mu.Unlock()
	essential := def
	essential.Essential = true
	if err := c.UpsertTopic(t.Context(), realm, "t", essential); err != nil {
		t.Fatal(err)
	}
	close(hold)
	wait(t, done)
	if d, _ := lookup(t, c, "t"); !d.Essential {
		t.Fatalf("the answer read before the upsert was kept: %+v", d)
	}
}

func wait[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}
}

// A cache holds no more than it is allowed, whatever it is asked.
func TestTTLHoldsAtMostItsBound(t *testing.T) {
	t.Parallel()
	clock := notifytest.NewClock(time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC))
	c := cache.NewTTL[int, int](ttl, 10, clock)
	load := func(v int) func() (int, bool, error) {
		return func() (int, bool, error) { return v, true, nil }
	}
	for i := range 100 {
		if got, ok, err := c.Get(i, load(i)); got != i || !ok || err != nil {
			t.Fatalf("Get(%d) = %d, %v, %v", i, got, ok, err)
		}
	}
	if got := c.Len(); got != 10 {
		t.Fatalf("holds %d answers, want 10", got)
	}
	c.Clear()
	if got := c.Len(); got != 0 {
		t.Fatalf("holds %d answers after Clear", got)
	}
}
