package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// The streams of a process share a connection to each server (R-09). A connection per stream meets the
// server's maxclients, and the client's pool settings do not bound pub/sub connections, so a few
// thousand open tabs, or one session opening streams in a loop, would take every connection the server
// has, and with it the queue's pre-check, the quota counter and the nudges of everyone else.
const (
	// nudgeBuffer is how many nudges a subscription holds for a reader that is busy. One that falls
	// further behind loses the newest, which the stream may: it is at-most-once (D15), and the reader's
	// count is recomputed on its next connect. It must not stall the others on the connection.
	nudgeBuffer = 64
	// closeWait bounds how long Close waits for the server to confirm it dropped a subscription.
	closeWait = 5 * time.Second
	// pingEvery and deadAfter find a connection that stopped answering without failing: nothing would be
	// heard on it again, by anyone.
	pingEvery = 5 * time.Second
	deadAfter = 3

	retryFirst   = 100 * time.Millisecond
	retryCeiling = 5 * time.Second
)

var errStreamClosed = errors.New("redis stream: closed")

// hub is one connection's worth of subscriptions. Everything on it is guarded by mu.
type hub struct {
	node *goredis.Client // the server the connection is to
	// ctx is what the connection is read and written under. It is nobody's request: the connection is
	// shared, so no one stream's end may cancel it, and the client's own timeouts bound each call.
	ctx context.Context
	// resume says to subscribe again on a new connection when one is lost. In a cluster the
	// subscriptions end instead: the slot may have moved, and a client that reconnects is routed anew.
	resume bool
	moved  func() // the server says a slot is not its own

	mu        sync.Mutex
	ps        *goredis.PubSub // nil: not connected
	topics    map[string]*topic
	pending   []pending // the commands awaiting a reply, in the order sent, which is the order of replies
	quiet     int       // pings sent since anything was heard
	restoring bool
	closed    bool
	done      chan struct{} // closed with the hub
}

// topic is one server-side subscription and the streams that share it.
type topic struct {
	subs  map[*subscription]struct{}
	live  bool    // the server has confirmed it at least once
	state *answer // of the subscribe last sent
}

// answer is the server's word on one subscribe. It is set under the hub's mutex and read after done.
type answer struct {
	done     chan struct{}
	answered bool
	err      error
}

func newAnswer() *answer { return &answer{done: make(chan struct{})} }

func (a *answer) give(err error) {
	if !a.answered {
		a.answered, a.err = true, err
		close(a.done)
	}
}

type command string

const (
	cmdSubscribe   command = "ssubscribe"
	cmdUnsubscribe command = "sunsubscribe"
	cmdPing        command = "ping"
)

type pending struct {
	cmd    command
	key    string
	answer *answer       // of a subscribe
	gone   chan struct{} // of an unsubscribe somebody waits on
}

func newHub(ctx context.Context, node *goredis.Client, resume bool, moved func()) *hub {
	return &hub{
		node: node, ctx: context.WithoutCancel(ctx), resume: resume, moved: moved,
		topics: map[string]*topic{}, done: make(chan struct{}),
	}
}

// join adds a subscriber to key, subscribing on the server if it is the first.
func (h *hub) join(key string) (*subscription, *answer, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.connectLocked(); err != nil {
		return nil, nil, err
	}
	t := h.topics[key]
	if t == nil {
		t = &topic{subs: map[*subscription]struct{}{}, state: newAnswer()}
		h.topics[key] = t
		if err := h.sendLocked(pending{cmd: cmdSubscribe, key: key, answer: t.state}); err != nil {
			delete(h.topics, key)
			return nil, nil, err
		}
	}
	sub := &subscription{hub: h, key: key, topic: t, ids: make(chan string, nudgeBuffer)}
	t.subs[sub] = struct{}{}
	return sub, t.state, nil
}

// connectLocked makes the connection, subscribed to every key the hub holds.
func (h *hub) connectLocked() error {
	if h.closed {
		return errStreamClosed
	}
	if h.ps != nil {
		return nil
	}
	ps := h.node.SSubscribe(h.ctx) // dials when first used
	h.ps, h.quiet = ps, 0
	// One key to a command: a cluster refuses one that names several slots.
	for key, t := range h.topics {
		t.state = newAnswer()
		if err := h.sendLocked(pending{cmd: cmdSubscribe, key: key, answer: t.state}); err != nil {
			return err
		}
	}
	go h.read(ps)
	go h.watch(ps)
	return nil
}

// sendLocked writes one command and remembers that a reply is owed. A write that fails loses the
// connection.
func (h *hub) sendLocked(p pending) error {
	var err error
	switch p.cmd {
	case cmdSubscribe:
		err = h.ps.SSubscribe(h.ctx, p.key)
	case cmdUnsubscribe:
		err = h.ps.SUnsubscribe(h.ctx, p.key)
	case cmdPing:
		err = h.ps.Ping(h.ctx)
	}
	if err != nil {
		h.dropLocked(err)
		return err
	}
	h.pending = append(h.pending, p)
	return nil
}

// read takes what the server sends on ps until ps is no longer the hub's connection.
func (h *hub) read(ps *goredis.PubSub) {
	for {
		msg, err := ps.Receive(h.ctx)
		h.mu.Lock()
		if h.ps != ps {
			h.mu.Unlock()
			return
		}
		var reply goredis.Error
		switch {
		case err == nil:
			h.quiet = 0
			h.heardLocked(msg)
		case errors.As(err, &reply):
			h.quiet = 0
			h.refusedLocked(err)
		default:
			h.dropLocked(err)
		}
		lost := h.ps != ps
		h.mu.Unlock()
		if lost {
			return
		}
	}
}

// watch pings ps, and gives it up when nothing comes back.
func (h *hub) watch(ps *goredis.PubSub) {
	tick := time.NewTicker(pingEvery)
	defer tick.Stop()
	for {
		select {
		case <-h.done:
			return
		case <-tick.C:
		}
		h.mu.Lock()
		switch {
		case h.ps != ps:
		case h.quiet >= deadAfter:
			h.dropLocked(errors.New("redis stream: the subscriber connection stopped answering"))
		default:
			h.quiet++
			_ = h.sendLocked(pending{cmd: cmdPing})
		}
		lost := h.ps != ps
		h.mu.Unlock()
		if lost {
			return
		}
	}
}

func (h *hub) heardLocked(msg any) {
	switch m := msg.(type) {
	case *goredis.Message:
		if t := h.topics[m.Channel]; t != nil {
			for s := range t.subs {
				select {
				case s.ids <- m.Payload:
				default: // this one is behind; the others are not held up for it
				}
			}
		}
	case *goredis.Pong:
		if len(h.pending) > 0 && h.pending[0].cmd == cmdPing {
			h.pending = h.pending[1:]
		}
	case *goredis.Subscription:
		if len(h.pending) > 0 && string(h.pending[0].cmd) == m.Kind && h.pending[0].key == m.Channel {
			p := h.pending[0]
			h.pending = h.pending[1:]
			if t := h.topics[p.key]; p.answer != nil && t != nil && t.state == p.answer {
				t.live = true
			}
			if p.answer != nil {
				p.answer.give(nil)
			}
			if p.gone != nil {
				close(p.gone)
			}
			return
		}
		if m.Kind == string(cmdUnsubscribe) {
			// Nobody asked: the server gave the slot away. Its streams end, and their clients reconnect.
			h.moved()
			if t := h.topics[m.Channel]; t != nil {
				t.state.give(errors.New("redis stream: the server dropped the subscription"))
				h.endTopicLocked(m.Channel, t)
			}
		}
	}
}

// refusedLocked takes an error the server replied with: it is the answer to the oldest command owed one.
func (h *hub) refusedLocked(err error) {
	if len(h.pending) == 0 {
		h.dropLocked(err)
		return
	}
	p := h.pending[0]
	h.pending = h.pending[1:]
	if strings.HasPrefix(err.Error(), "MOVED") {
		h.moved()
	}
	switch p.cmd {
	case cmdSubscribe:
		p.answer.give(classify(err))
		if t := h.topics[p.key]; t != nil && t.state == p.answer {
			h.endTopicLocked(p.key, t)
		}
	case cmdUnsubscribe:
		if p.gone != nil {
			close(p.gone)
		}
	case cmdPing:
	}
}

// dropLocked gives up the connection. Whoever awaits a reply is told, and the subscriptions are made
// again on a new connection, or ended where they cannot be. Nothing published meanwhile is replayed
// (D15).
func (h *hub) dropLocked(cause error) {
	if h.ps == nil {
		return
	}
	_ = h.ps.Close()
	h.ps = nil
	for _, p := range h.pending {
		if p.answer != nil {
			p.answer.give(fmt.Errorf("redis stream: the connection was lost: %w", cause))
		}
		if p.gone != nil {
			close(p.gone) // the server drops a connection's subscriptions with it
		}
	}
	h.pending = nil
	// A subscription never confirmed is not made again: its caller was just told it failed.
	for key, t := range h.topics {
		if !h.resume || !t.live || errors.Is(cause, goredis.ErrClosed) {
			h.endTopicLocked(key, t)
		}
	}
	if len(h.topics) > 0 && !h.restoring {
		h.restoring = true
		go h.restore()
	}
}

// restore makes the connection again, backing off while it cannot.
func (h *hub) restore() {
	for delay := retryFirst; ; delay = min(2*delay, retryCeiling) {
		h.mu.Lock()
		if h.closed || h.ps != nil || len(h.topics) == 0 || h.connectLocked() == nil {
			h.restoring = false
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
		select {
		case <-h.done:
			return
		case <-time.After(delay):
		}
	}
}

func (h *hub) endTopicLocked(key string, t *topic) {
	for s := range t.subs {
		h.endLocked(s)
	}
	if h.topics[key] == t {
		delete(h.topics, key)
	}
}

func (h *hub) endLocked(s *subscription) {
	if !s.ended {
		s.ended = true
		delete(s.topic.subs, s)
		close(s.ids) // nothing sends to it any more: sends are made under mu, to the members of a topic
	}
}

// leave ends one stream, and the server-side subscription with the last of them. It returns when the
// server has dropped that, or the connection it was on is gone.
func (h *hub) leave(s *subscription) {
	h.mu.Lock()
	unwatch := s.unwatch
	var gone chan struct{}
	if !s.ended {
		h.endLocked(s)
		if h.topics[s.key] == s.topic && len(s.topic.subs) == 0 {
			delete(h.topics, s.key)
			if h.ps != nil {
				gone = make(chan struct{})
				if h.sendLocked(pending{cmd: cmdUnsubscribe, key: s.key, gone: gone}) != nil {
					gone = nil
				}
			}
		}
	}
	h.mu.Unlock()
	if unwatch != nil {
		unwatch()
	}
	if gone != nil {
		select {
		case <-gone:
		case <-time.After(closeWait):
		}
	}
}

// close ends every stream and the connection.
func (h *hub) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	close(h.done)
	h.dropLocked(goredis.ErrClosed)
	for key, t := range h.topics {
		t.state.give(errStreamClosed)
		h.endTopicLocked(key, t)
	}
}

// subscription is one relay's live view of one identity's nudges: the notification
// ids published to the identity's stream, from the moment Subscribe returned.
type subscription struct {
	hub     *hub
	key     string
	topic   *topic
	ids     chan string
	ended   bool        // ids is closed; guarded by hub.mu
	once    sync.Once   // of Close
	unwatch func() bool // stops watching Subscribe's context; guarded by hub.mu
}

// IDs delivers the notification id of each nudge, in the order published, and is
// closed when the subscription ends: its context ended, it was closed, or the
// connection could not be kept.
func (s *subscription) IDs() <-chan string { return s.ids }

// Close ends the subscription and returns when the server has dropped it, unless
// another stream of this process still shares it, so a count of subscribers read
// afterwards reflects it. It is safe to call more than once.
func (s *subscription) Close() error {
	s.once.Do(func() { s.hub.leave(s) })
	return nil
}
