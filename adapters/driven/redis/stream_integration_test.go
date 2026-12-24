//go:build integration

package redis_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/truongpx396/intel-notification/adapters/driven/redis"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
	"github.com/truongpx396/intel-notification/internal/redistest"
	"github.com/truongpx396/intel-notification/ports"
)

func identity(realm domain.Realm, tenant, recipient string) domain.Identity {
	return domain.Identity{
		Realm:     realm,
		Tenant:    domain.Tenant{Kind: "workspace", ID: tenant},
		Recipient: domain.Recipient{Kind: "user", ID: recipient},
	}
}

// Three identities that differ in one component each, with the stream key and hash
// slot of each, computed with Python's hashlib over the canonical encoding in
// data-model.md and the CRC16 above, not by this repository's code.
var streams = []struct {
	name string
	id   domain.Identity
	key  string
	slot int
}{
	{"workspace w1, user u1", identity("aisat", "w1", "u1"),
		"notify:inbox:{f0072fa3f1ee37a2e7c239330a27dc874f5d80b52732d40e27fcc3eae00dae7c}", 1522},
	{"workspace w2, the same user id u1", identity("aisat", "w2", "u1"),
		"notify:inbox:{abd15b04d221127f0d182760f126c4f1fa873bd7565c6b7c2b7232f2f23154ca}", 740},
	{"workspace w1, another user u2", identity("aisat", "w1", "u2"),
		"notify:inbox:{67608aaa44e9d8fbd21447ace746d27d66dbe64f5b806ffd68c08a0ab4f41d97}", 5903},
}

const wait = 10 * time.Second

func newStream(t *testing.T) (*redis.Stream, *goredis.Client) {
	t.Helper()
	db := redistest.New(t)
	return redis.NewStream(db.Client), db.Client
}

// ownRealm is a realm no other test uses. Redis keeps pub/sub outside the key
// space: a channel is shared by every database on the server, so redistest's
// private database does not keep one test from hearing another's nudges. A test
// that publishes does it as an identity of its own, derived from its database.
func ownRealm(t *testing.T, rdb *goredis.Client) domain.Realm {
	t.Helper()
	return domain.Realm(fmt.Sprintf("t%d", rdb.Options().DB))
}

// rawSubscribe listens on one literal shard channel through plain go-redis, with
// the subscription confirmed before it returns, so what it hears is what was
// published to that exact name and nothing the stream chose for it.
func rawSubscribe(t *testing.T, rdb *goredis.Client, channel string) <-chan *goredis.Message {
	t.Helper()
	ps := rdb.SSubscribe(t.Context(), channel)
	t.Cleanup(func() { _ = ps.Close() })
	if _, err := ps.Receive(t.Context()); err != nil {
		t.Fatalf("subscribe %s: %v", channel, err)
	}
	return ps.Channel()
}

func nextMessage(t *testing.T, ch <-chan *goredis.Message) *goredis.Message {
	t.Helper()
	select {
	case m, ok := <-ch:
		if !ok {
			t.Fatal("the subscription closed before a message arrived")
		}
		return m
	case <-time.After(wait):
		t.Fatalf("no message within %v", wait)
		return nil
	}
}

// The Redis stream runs the table the in-memory stream runs (notifytest.StreamContract), so what a
// relay's unit test sees of the live path is what Redis gives it: isolation between identities, order,
// no replay, Close and context semantics, and the refusal of a nudge of nothing.
func TestStreamRunsTheStreamContract(t *testing.T) {
	t.Parallel()
	notifytest.StreamContract(t, func(t *testing.T) notifytest.LiveStream {
		t.Helper()
		s, _ := newStream(t)
		return s
	})
}

// The keys are the frozen ones, which are literal names every other test must stay
// off (ownRealm), so this is one sequence with the server to itself.
//
// First, what Redis holds: the channel a subscription made is read back from the
// server and not from the code that named it, and its slot is the slot of its hash
// tag, so sharded pub/sub keeps a recipient's stream on one node. Then what is
// published: a nudge arrives on the identity's key and no other, whichever
// component the others differ in, and carries the notification id and nothing else
// (D16, NR-024).
func TestStreamUsesTheFrozenKeys(t *testing.T) {
	t.Parallel()
	s, rdb := newStream(t)

	for _, st := range streams {
		sub, err := s.Subscribe(t.Context(), st.id)
		if err != nil {
			t.Fatalf("%s: Subscribe: %v", st.name, err)
		}
		channels, err := rdb.PubSubShardChannels(t.Context(), st.key).Result()
		if err != nil {
			t.Fatalf("PUBSUB SHARDCHANNELS: %v", err)
		}
		if len(channels) != 1 || channels[0] != st.key {
			t.Fatalf("%s: Redis holds %q, want exactly %q", st.name, channels, st.key)
		}
		if got := slot(channels[0]); got != st.slot {
			t.Fatalf("%s: the key is on slot %d, want %d, the slot of its hash tag: the braces were dropped", st.name, got, st.slot)
		}
		if err := sub.Close(); err != nil {
			t.Fatalf("%s: Close: %v", st.name, err)
		}
	}

	heard := map[string]<-chan *goredis.Message{}
	for _, st := range streams {
		heard[st.key] = rawSubscribe(t, rdb, st.key)
	}
	for _, pub := range streams {
		if err := s.Publish(t.Context(), pub.id, "n-1"); err != nil {
			t.Fatalf("%s: Publish: %v", pub.name, err)
		}
		if m := nextMessage(t, heard[pub.key]); m.Channel != pub.key || m.Payload != "n-1" {
			t.Fatalf("%s: heard %q on %q, want exactly the id n-1 on %q", pub.name, m.Payload, m.Channel, pub.key)
		}
		// A misrouted copy would be a listener's first message, ahead of its sentinel.
		for _, other := range streams {
			if other.key == pub.key {
				continue
			}
			if err := rdb.SPublish(t.Context(), other.key, "sentinel").Err(); err != nil {
				t.Fatalf("SPUBLISH sentinel: %v", err)
			}
			if m := nextMessage(t, heard[other.key]); m.Payload != "sentinel" {
				t.Fatalf("%s heard %q, the nudge published for %s", other.name, m.Payload, pub.name)
			}
		}
	}
}

// A subscription ends when its context ends or it is closed, and leaves nothing
// subscribed on the server.
func TestSubscriptionEnds(t *testing.T) {
	t.Parallel()
	numSub := func(t *testing.T, rdb *goredis.Client, key string) int64 {
		t.Helper()
		n, err := rdb.PubSubShardNumSub(t.Context(), key).Result()
		if err != nil {
			t.Fatalf("PUBSUB SHARDNUMSUB: %v", err)
		}
		return n[key]
	}
	drained := func(t *testing.T, ids <-chan string) {
		t.Helper()
		select {
		case _, ok := <-ids:
			if ok {
				t.Fatal("a nudge arrived on an ended subscription")
			}
		case <-time.After(wait):
			t.Fatal("IDs() still open after the subscription ended")
		}
	}

	t.Run("the context ends", func(t *testing.T) {
		t.Parallel()
		s, rdb := newStream(t)
		id := identity(ownRealm(t, rdb), "w1", "u1")
		ctx, cancel := context.WithCancel(t.Context())
		sub, err := s.Subscribe(ctx, id)
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		if got := numSub(t, rdb, domain.StreamKey(id)); got != 1 {
			t.Fatalf("subscribers on the key = %d, want 1", got)
		}
		cancel()
		drained(t, sub.IDs())
	})
	t.Run("Close is called, twice", func(t *testing.T) {
		t.Parallel()
		s, rdb := newStream(t)
		id := identity(ownRealm(t, rdb), "w1", "u1")
		sub, err := s.Subscribe(t.Context(), id)
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		if err := sub.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := sub.Close(); err != nil {
			t.Fatalf("the second Close = %v, want nil", err)
		}
		select {
		case _, ok := <-sub.IDs():
			if ok {
				t.Fatal("a nudge arrived after Close")
			}
		default:
			t.Fatal("IDs() was still open when Close returned: Close waits for the pump to stop")
		}
		if got := numSub(t, rdb, domain.StreamKey(id)); got != 0 {
			t.Fatalf("subscribers on the key after Close = %d, want 0: Close returns when the server has dropped it", got)
		}
	})
}

// A fault no retry fixes is permanent, so the in-app channel rejects it at once;
// every other fault is the transient kind (D10, D12).
func TestPublishClassifiesWhatARetryCannotFix(t *testing.T) {
	t.Parallel()
	t.Run("the server refuses the command for this user", func(t *testing.T) {
		t.Parallel()
		db := redistest.New(t)
		name := fmt.Sprintf("nopublish-%d", db.Index)
		if err := db.Client.Do(t.Context(), "ACL", "SETUSER", name, "on", ">pw", "~*", "&*", "+@all", "-spublish").Err(); err != nil {
			t.Fatalf("ACL SETUSER: %v", err)
		}
		t.Cleanup(func() { _ = db.Client.Do(t.Context(), "ACL", "DELUSER", name).Err() })
		opts := *db.Client.Options()
		opts.Username, opts.Password = name, "pw"
		limited := goredis.NewClient(&opts)
		defer limited.Close()

		err := redis.NewStream(limited).Publish(t.Context(), identity(ownRealm(t, db.Client), "w1", "u1"), "n-1")
		if !errors.Is(err, domain.ErrPermanent) {
			t.Fatalf("Publish refused by the server = %v, want an error wrapping ErrPermanent", err)
		}
	})
	t.Run("the server refuses the subscription", func(t *testing.T) {
		t.Parallel()
		db := redistest.New(t)
		name := fmt.Sprintf("nosubscribe-%d", db.Index)
		if err := db.Client.Do(t.Context(), "ACL", "SETUSER", name, "on", ">pw", "~*", "&*", "+@all", "-ssubscribe").Err(); err != nil {
			t.Fatalf("ACL SETUSER: %v", err)
		}
		t.Cleanup(func() { _ = db.Client.Do(t.Context(), "ACL", "DELUSER", name).Err() })
		opts := *db.Client.Options()
		opts.Username, opts.Password = name, "pw"
		limited := goredis.NewClient(&opts)
		defer limited.Close()

		sub, err := redis.NewStream(limited).Subscribe(t.Context(), identity(ownRealm(t, db.Client), "w1", "u1"))
		if err == nil {
			_ = sub.Close()
			t.Fatal("Subscribe refused by the server succeeded: a relay would sit on a stream that never delivers")
		}
		if !errors.Is(err, domain.ErrPermanent) {
			t.Fatalf("Subscribe refused by the server = %v, want an error wrapping ErrPermanent", err)
		}
	})
	t.Run("the server cannot be reached", func(t *testing.T) {
		t.Parallel()
		db := redistest.New(t)
		s := redis.NewStream(db.Client)
		if err := db.Client.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		err := s.Publish(t.Context(), identity(ownRealm(t, db.Client), "w1", "u1"), "n-1")
		if err == nil || errors.Is(err, domain.ErrPermanent) {
			t.Fatalf("Publish on a closed client = %v, want a transient error: the server may be back for the retry", err)
		}
	})
}

// R-09. One process holds one connection for its live streams, however many there are, and one
// server-side subscription per identity however many of that identity's clients are connected.
func TestTheStreamsOfAProcessShareOneConnection(t *testing.T) {
	t.Parallel()
	db := redistest.New(t)
	opts := *db.Client.Options()
	opts.ClientName = fmt.Sprintf("hub-%d", db.Index)
	rdb := goredis.NewClient(&opts)
	t.Cleanup(func() { _ = rdb.Close() })
	s := redis.NewStream(rdb)
	t.Cleanup(func() { _ = s.Close() })
	realm := ownRealm(t, db.Client)

	// The server says which of the client's connections subscribe to shard channels, and how many.
	subscribers := func() (conns, channels int) {
		list, err := db.Client.ClientList(t.Context()).Result()
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(list, "\n") {
			if !strings.Contains(line, "name="+opts.ClientName+" ") {
				continue
			}
			for _, f := range strings.Fields(line) {
				if v, ok := strings.CutPrefix(f, "ssub="); ok {
					n, _ := strconv.Atoi(v)
					if n > 0 {
						conns, channels = conns+1, channels+n
					}
				}
			}
		}
		return conns, channels
	}
	var subs []ports.Subscription
	for i := range 4 {
		sub, err := s.Subscribe(t.Context(), identity(realm, "w1", fmt.Sprintf("u%d", i%3)))
		if err != nil {
			t.Fatal(err)
		}
		subs = append(subs, sub)
	}
	if conns, channels := subscribers(); conns != 1 || channels != 3 {
		t.Errorf("four streams of three identities hold %d connections and %d subscriptions, want 1 and 3", conns, channels)
	}
	u0 := identity(realm, "w1", "u0")
	if err := s.Publish(t.Context(), u0, "n-1"); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []ports.Subscription{subs[0], subs[3]} {
		if got := nudge(t, sub); got != "n-1" {
			t.Errorf("a stream of u0 heard %q, want n-1", got)
		}
	}
	// Leaving does not take the subscription from the other.
	if err := subs[0].Close(); err != nil {
		t.Fatal(err)
	}
	if _, channels := subscribers(); channels != 3 {
		t.Errorf("after one of u0's two streams left, %d subscriptions, want 3", channels)
	}
	if err := s.Publish(t.Context(), u0, "n-2"); err != nil {
		t.Fatal(err)
	}
	if got := nudge(t, subs[3]); got != "n-2" {
		t.Errorf("u0's other stream heard %q, want n-2", got)
	}
	if err := subs[3].Close(); err != nil {
		t.Fatal(err)
	}
	if _, channels := subscribers(); channels != 2 {
		t.Errorf("after both of u0's streams left, %d subscriptions, want 2: the server is told", channels)
	}
}

// A stream nobody reads does not hold the others up: they share a connection.
func TestASlowStreamDoesNotStallTheOthers(t *testing.T) {
	t.Parallel()
	s, rdb := newStream(t)
	realm := ownRealm(t, rdb)
	slow, fast := identity(realm, "w1", "slow"), identity(realm, "w1", "fast")
	stuck, err := s.Subscribe(t.Context(), slow)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stuck.Close() })
	live, err := s.Subscribe(t.Context(), fast)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	for i := range 500 {
		if err := s.Publish(t.Context(), slow, fmt.Sprintf("n-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Publish(t.Context(), fast, "n-fast"); err != nil {
		t.Fatal(err)
	}
	if got := nudge(t, live); got != "n-fast" {
		t.Errorf("the other stream heard %q, want n-fast", got)
	}
}

// A connection that drops is made again, with every subscription on it.
func TestADroppedConnectionIsSubscribedAgain(t *testing.T) {
	t.Parallel()
	db := redistest.New(t)
	opts := *db.Client.Options()
	opts.ClientName = fmt.Sprintf("drop-%d", db.Index)
	rdb := goredis.NewClient(&opts)
	t.Cleanup(func() { _ = rdb.Close() })
	s := redis.NewStream(rdb)
	t.Cleanup(func() { _ = s.Close() })
	id := identity(ownRealm(t, db.Client), "w1", "u1")
	sub, err := s.Subscribe(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Close() })
	// Only this test's connection: the server is shared, and killing every subscriber would kill the
	// others' too.
	list, err := db.Client.ClientList(t.Context()).Result()
	if err != nil {
		t.Fatal(err)
	}
	killed := 0
	for _, line := range strings.Split(list, "\n") {
		if strings.Contains(line, "name="+opts.ClientName+" ") && strings.Contains(line, " ssub=1 ") {
			cid, _, _ := strings.Cut(strings.TrimPrefix(line, "id="), " ")
			n, err := db.Client.ClientKillByFilter(t.Context(), "ID", cid).Result()
			if err != nil {
				t.Fatal(err)
			}
			killed += int(n)
		}
	}
	if killed != 1 {
		t.Fatalf("killed %d subscriber connections, want the one", killed)
	}
	deadline := time.After(wait)
	for {
		if err := s.Publish(t.Context(), id, "n-after"); err != nil && errors.Is(err, domain.ErrPermanent) {
			t.Fatal(err)
		}
		select {
		case got, open := <-sub.IDs():
			if !open {
				t.Fatal("the subscription ended, want it to survive the reconnect")
			}
			if got == "n-after" {
				return
			}
		case <-time.After(100 * time.Millisecond):
		case <-deadline:
			t.Fatal("nothing heard after the connection dropped")
		}
	}
}

func nudge(t *testing.T, sub ports.Subscription) string {
	t.Helper()
	select {
	case id, ok := <-sub.IDs():
		if !ok {
			t.Fatal("the subscription closed")
		}
		return id
	case <-time.After(wait):
		t.Fatal("no nudge")
		return ""
	}
}

// In a cluster a connection is per server, found by the key's slot, and holds shard channels of
// different slots. The contract is the single server's; a lost connection ends its streams instead,
// because the slot may have moved and a client that reconnects is routed anew.
func TestTheStreamOverACluster(t *testing.T) {
	t.Parallel()
	cc := redistest.Cluster(t, "cluster-stream")
	newStream := func(t *testing.T) notifytest.LiveStream {
		t.Helper()
		s := redis.NewStream(cc)
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	t.Run("contract", func(t *testing.T) {
		t.Parallel()
		notifytest.StreamContract(t, newStream)
	})
	t.Run("one connection, and it ends its streams when it is lost", func(t *testing.T) {
		t.Parallel()
		name := "cluster-hub"
		own := redistest.Cluster(t, name)
		s := redis.NewStream(own)
		t.Cleanup(func() { _ = s.Close() })
		var subs []ports.Subscription
		for _, user := range []string{"u1", "u2", "u3"} { // three slots
			sub, err := s.Subscribe(t.Context(), identity("cluster", "w1", user))
			if err != nil {
				t.Fatal(err)
			}
			subs = append(subs, sub)
		}
		node, err := own.MasterForKey(t.Context(), "any")
		if err != nil {
			t.Fatal(err)
		}
		list, err := node.ClientList(t.Context()).Result()
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, line := range strings.Split(list, "\n") {
			if strings.Contains(line, "name="+name+" ") && strings.Contains(line, " ssub=3 ") {
				id, _, _ := strings.Cut(strings.TrimPrefix(line, "id="), " ")
				ids = append(ids, id)
			}
		}
		if len(ids) != 1 {
			t.Fatalf("%d connections hold the three streams, want 1:\n%s", len(ids), list)
		}
		if err := s.Publish(t.Context(), identity("cluster", "w1", "u2"), "n-1"); err != nil {
			t.Fatal(err)
		}
		if got := nudge(t, subs[1]); got != "n-1" {
			t.Errorf("u2 heard %q, want n-1", got)
		}
		if _, err := node.ClientKillByFilter(t.Context(), "ID", ids[0]).Result(); err != nil {
			t.Fatal(err)
		}
		for _, sub := range subs {
			select {
			case got, open := <-sub.IDs():
				if open {
					t.Fatalf("heard %q on a lost connection", got)
				}
			case <-time.After(wait):
				t.Fatal("a stream stayed open over a lost connection")
			}
		}
		// The next subscription is on a new connection.
		sub, err := s.Subscribe(t.Context(), identity("cluster", "w1", "u1"))
		if err != nil {
			t.Fatalf("Subscribe after the loss: %v", err)
		}
		t.Cleanup(func() { _ = sub.Close() })
		if err := s.Publish(t.Context(), identity("cluster", "w1", "u1"), "n-2"); err != nil {
			t.Fatal(err)
		}
		if got := nudge(t, sub); got != "n-2" {
			t.Errorf("heard %q, want n-2", got)
		}
	})
}

// Close does not return until the server has said it dropped the subscription: the replies are held
// back here, so an unsubscribe that only wrote its command would return at once.
func TestCloseWaitsForTheServerToDropTheSubscription(t *testing.T) {
	t.Parallel()
	db := redistest.New(t)
	gate := &replyGate{}
	opts := *db.Client.Options()
	dial := (&net.Dialer{}).DialContext
	opts.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return gatedConn{Conn: conn, gate: gate}, nil
	}
	rdb := goredis.NewClient(&opts)
	t.Cleanup(func() { _ = rdb.Close() })
	s := redis.NewStream(rdb)
	t.Cleanup(func() { _ = s.Close() })
	sub, err := s.Subscribe(t.Context(), identity(ownRealm(t, db.Client), "w1", "u1"))
	if err != nil {
		t.Fatal(err)
	}

	open := gate.hold()
	closed := make(chan error, 1)
	go func() { closed <- sub.Close() }()
	select {
	case <-closed:
		t.Fatal("Close returned before the server answered")
	case <-time.After(200 * time.Millisecond):
	}
	open()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close = %v, want nil", err)
		}
	case <-time.After(wait):
		t.Fatal("Close did not return once the server answered")
	}
}

// replyGate holds back what a server sends, while it is shut.
type replyGate struct{ shut atomic.Pointer[chan struct{}] }

func (g *replyGate) hold() (open func()) {
	ch := make(chan struct{})
	g.shut.Store(&ch)
	return func() { close(ch) }
}

type gatedConn struct {
	net.Conn
	gate *replyGate
}

func (c gatedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if ch := c.gate.shut.Load(); ch != nil {
		<-*ch
	}
	return n, err
}
