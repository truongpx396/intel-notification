package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	goredis "github.com/redis/go-redis/v9"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// Stream is the Redis ports.StreamPublisher (D16) and the subscribing end the
// relay reads.
//
// A nudge is the notification id and nothing else, published with SPUBLISH on
// domain.StreamKey: the hash of the whole identity, in a Redis Cluster hash tag.
// So a recipient's stream is one shard channel on one slot, a subscriber reaches
// only the identity it subscribed as, and the relay loads whatever a nudge names
// under that same identity, which makes a misrouted or forged one show nothing.
//
// It is at-most-once and a fast path, never the record (D15): a nudge nobody hears
// is not a fault, and the unread count is recomputed from the store on every
// connect. What Publish does return as an error is for the caller to classify: one
// that wraps domain.ErrPermanent no retry will fix, and any other is transient.
type Stream struct {
	rdb goredis.UniversalClient

	mu     sync.Mutex
	hubs   map[*goredis.Client]*hub // one per server: its connection, shared by the streams it serves
	closed bool
}

var (
	_ ports.StreamPublisher  = (*Stream)(nil)
	_ ports.StreamSubscriber = (*Stream)(nil)
)

// NewStream returns a stream over rdb. A cluster client routes by the key's slot;
// a single node needs Redis 7.0 for sharded pub/sub. Close it to release the
// connections its subscriptions share.
func NewStream(rdb goredis.UniversalClient) *Stream {
	return &Stream{rdb: rdb, hubs: map[*goredis.Client]*hub{}}
}

// Publish implements ports.StreamPublisher. An identity with an empty component
// or an empty notification id has nothing to nudge and is refused as permanent:
// the key of an identity is only a scope when every part of it is set.
func (s *Stream) Publish(ctx context.Context, id domain.Identity, notificationID string) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("redis stream: %w: %w", domain.ErrPermanent, err)
	}
	if notificationID == "" {
		return fmt.Errorf("redis stream: %w: no notification id to nudge", domain.ErrPermanent)
	}
	if err := s.rdb.SPublish(ctx, domain.StreamKey(id), notificationID).Err(); err != nil {
		return fmt.Errorf("redis stream: publish: %w", classify(err))
	}
	return nil
}

// classify marks the faults a retry cannot fix, and only those a Redis server
// itself reported: an ACL that refuses the command for this user, and a server
// that does not have it (sharded pub/sub arrived in Redis 7.0). Both wait on an
// operator, so they are dead-lettered with their reason at once. Everything else,
// a dropped connection, a loading dataset, a failover, a moved slot, passes with
// the error as it came, for the caller to retry.
func classify(err error) error {
	if err == nil {
		return nil
	}
	var server goredis.Error
	if !errors.As(err, &server) {
		return err
	}
	msg := err.Error()
	if strings.HasPrefix(msg, "NOPERM") || strings.HasPrefix(msg, "ERR unknown command") {
		return fmt.Errorf("%w: %w", domain.ErrPermanent, err)
	}
	return err
}

// Subscribe opens id's stream. It returns once the server has confirmed the
// subscription, so anything published afterwards is delivered. ctx bounds the
// subscription as well as the call. A relay passes the authenticated session's
// identity, never one a client supplied (D16).
//
// Streams share the connection to the server that holds their keys, and streams
// of one identity share one subscription on it.
func (s *Stream) Subscribe(ctx context.Context, id domain.Identity) (ports.Subscription, error) {
	if err := id.Validate(); err != nil {
		return nil, fmt.Errorf("redis stream: %w: %w", domain.ErrPermanent, err)
	}
	key := domain.StreamKey(id)
	h, err := s.hubFor(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("redis stream: subscribe: %w", err)
	}
	sub, reply, err := h.join(key)
	if err != nil {
		return nil, fmt.Errorf("redis stream: subscribe: %w", classify(err))
	}
	select {
	case <-reply.done:
	case <-ctx.Done():
		_ = sub.Close()
		return nil, fmt.Errorf("redis stream: subscribe: %w", ctx.Err())
	}
	if reply.err != nil {
		_ = sub.Close()
		return nil, fmt.Errorf("redis stream: subscribe: %w", reply.err)
	}
	h.mu.Lock()
	sub.unwatch = context.AfterFunc(ctx, func() { _ = sub.Close() })
	h.mu.Unlock()
	return sub, nil
}

// hubFor is the shared connection to the server that serves key.
func (s *Stream) hubFor(ctx context.Context, key string) (*hub, error) {
	var (
		node   *goredis.Client
		resume bool
		moved  = func() {}
	)
	switch c := s.rdb.(type) {
	case *goredis.Client:
		node, resume = c, true
	case *goredis.ClusterClient:
		master, err := c.MasterForKey(ctx, key)
		if err != nil {
			return nil, err
		}
		node, moved = master, func() { c.ReloadState(context.WithoutCancel(ctx)) }
	default:
		return nil, fmt.Errorf("%w: a live stream needs a *redis.Client or a *redis.ClusterClient, not %T", domain.ErrPermanent, s.rdb)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errStreamClosed
	}
	h := s.hubs[node]
	if h == nil {
		h = newHub(ctx, node, resume, moved)
		s.hubs[node] = h
	}
	return h, nil
}

// Close ends every stream and the connections they shared. Publishing still works.
func (s *Stream) Close() error {
	s.mu.Lock()
	s.closed = true
	hubs := s.hubs
	s.hubs = map[*goredis.Client]*hub{}
	s.mu.Unlock()
	for _, h := range hubs {
		h.close()
	}
	return nil
}
