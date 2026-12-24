package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// maxJWKSBytes bounds what is read from a host's JWKS endpoint. A real key set is a few kilobytes.
const maxJWKSBytes = 1 << 20

// fetchTimeout bounds one fetch, which is nobody's request: the client's own timeout is shorter by
// default, and a replacement client may have none.
const fetchTimeout = 10 * time.Second

// Keys holds each realm's JWKS: the keys that realm's host signs recipient and producer tokens with. It
// fetches a realm's set on first use, keeps it for a while, and fetches again when a token names a key id
// the set does not hold, once and bounded, because the host may have rotated its keys (T050). A set it
// holds is served while it is fetched again, so a slow host holds up no request of its realm once the
// first set is in.
type Keys struct {
	client     *http.Client
	now        func() time.Time
	ttl        time.Duration
	minRefetch time.Duration
	allowHTTP  bool
	realms     map[domain.Realm]*realmKeys
}

// realmKeys is one realm's cached set. One fetch runs at a time, beside the requests: its mutex is never
// held across it.
type realmKeys struct {
	// gen counts the sets this has held: a caller that verified against one generation can tell a later one is there.
	gen       uint64
	url       string
	mu        sync.Mutex
	set       domain.KeySet
	have      bool
	lastTry   time.Time // the last fetch attempted, whether or not it succeeded
	lastError error
	inflight  chan struct{} // closed when the fetch in progress has been recorded; nil: none
}

// KeysOption configures Keys.
type KeysOption func(*Keys)

// WithHTTPClient sets the client the JWKS are fetched with. A redirect is never followed by the default
// client, and a replacement should not either: an endpoint that moves is the operator's to repoint.
func WithHTTPClient(c *http.Client) KeysOption { return func(k *Keys) { k.client = c } }

// WithClock sets the clock the cache and the refetch bound are read against.
func WithClock(now func() time.Time) KeysOption { return func(k *Keys) { k.now = now } }

// WithTTL sets how long a fetched set is used before it is fetched again. The default is ten minutes.
func WithTTL(d time.Duration) KeysOption { return func(k *Keys) { k.ttl = d } }

// WithMinRefetch sets the shortest interval between two fetches of one realm's set, however they come
// about: the ttl, an unknown key id, or a retry after a failure. It is what keeps a flood of tokens with
// invented key ids from becoming a flood of requests to the host, and an outage from becoming one. The
// default is one minute.
func WithMinRefetch(d time.Duration) KeysOption { return func(k *Keys) { k.minRefetch = d } }

// AllowInsecureHTTP permits a JWKS URL that is plain HTTP, for development and the e2e stack. Keys read in
// the clear can be replaced by anyone on the path, which would let them mint tokens for any recipient.
func AllowInsecureHTTP() KeysOption { return func(k *Keys) { k.allowHTTP = true } }

// NewKeys returns Keys over one JWKS URL per realm. A URL that cannot work is refused here, when the
// service starts: it must be absolute HTTPS (or HTTP with AllowInsecureHTTP), with a host and no
// credentials.
func NewKeys(urls map[domain.Realm]string, opts ...KeysOption) (*Keys, error) {
	k := &Keys{now: time.Now, ttl: 10 * time.Minute, minRefetch: time.Minute, realms: map[domain.Realm]*realmKeys{}}
	for _, opt := range opts {
		opt(k)
	}
	if k.client == nil {
		k.client = &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	for realm, raw := range urls {
		if err := realm.Validate(); err != nil {
			return nil, err
		}
		u, err := url.Parse(raw)
		switch {
		case err != nil:
			return nil, fmt.Errorf("the JWKS URL of realm %s is not a URL: %w", realm, err)
		case u.Scheme == "https", u.Scheme == "http" && k.allowHTTP:
		case u.Scheme == "http":
			return nil, fmt.Errorf("the JWKS URL of realm %s is plain HTTP: keys read in the clear can be replaced by anyone on the path", realm)
		default:
			return nil, fmt.Errorf("the JWKS URL of realm %s is not an absolute HTTPS URL", realm)
		}
		if u.Hostname() == "" || u.User != nil {
			return nil, fmt.Errorf("the JWKS URL of realm %s has no host, or carries credentials", realm)
		}
		k.realms[realm] = &realmKeys{url: raw}
	}
	return k, nil
}

// Realms lists the realms this holds keys for, sorted.
func (k *Keys) Realms() []domain.Realm {
	out := make([]domain.Realm, 0, len(k.realms))
	for realm := range k.realms {
		out = append(out, realm)
	}
	slices.Sort(out)
	return out
}

// Has reports whether realm is one this holds keys for.
func (k *Keys) Has(realm domain.Realm) bool { _, ok := k.realms[realm]; return ok }

// fetch reads and parses realm's JWKS. A set with no usable key is a failure, and says so: it would
// otherwise verify no one, silently.
func (k *Keys) fetch(ctx context.Context, rk *realmKeys) (domain.KeySet, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rk.url, nil) //nolint:gosec // G704: the URL is the operator's binding, never a caller's
	if err != nil {
		return domain.KeySet{}, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := k.client.Do(req) //nolint:gosec // G704: the same URL
	if err != nil {
		return domain.KeySet{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return domain.KeySet{}, fmt.Errorf("the endpoint answered %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBytes+1))
	if err != nil {
		return domain.KeySet{}, err
	}
	if len(body) > maxJWKSBytes {
		return domain.KeySet{}, fmt.Errorf("the key set is over %d bytes", maxJWKSBytes)
	}
	set, err := domain.ParseJWKS(body)
	if err != nil {
		return domain.KeySet{}, err
	}
	if set.Len() == 0 {
		return domain.KeySet{}, errors.New("the key set holds no key a token can be verified with")
	}
	return set, nil
}

// startLocked begins a fetch unless one is running, and returns what closes when it has been recorded. The
// fetch is nobody's request, so a caller that gives up does not fail it for everyone: a failure would keep
// the realm from being asked again for a whole interval. The caller holds rk.mu.
func (k *Keys) startLocked(ctx context.Context, rk *realmKeys) <-chan struct{} {
	if rk.inflight != nil {
		return rk.inflight
	}
	done := make(chan struct{})
	rk.inflight, rk.lastTry = done, k.now()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fetchTimeout)
	go func() {
		defer cancel()
		set, err := k.fetch(ctx, rk) // rk.url never changes
		rk.mu.Lock()
		defer rk.mu.Unlock()
		if err != nil {
			rk.lastError = err // the last good set is kept
		} else {
			rk.set, rk.have, rk.lastError = set, true, nil
			rk.gen++
		}
		rk.inflight = nil
		close(done)
	}()
	return done
}

// await waits for a fetch, or for the caller to give up on it.
func await(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// For returns realm's key set. A set that is held is returned at once, and fetched again beside the caller
// once it is older than the ttl or its last fetch failed: a fetch that fails keeps the last good set and
// uses it, so a host whose JWKS endpoint blinks does not sign everybody out, and is not tried again until
// the refetch interval has passed. A realm that holds no set yet is fetched while the caller waits. A realm
// that has never been fetched has no keys, which is an error and not an empty set.
func (k *Keys) For(ctx context.Context, realm domain.Realm) (domain.KeySet, error) {
	set, _, err := k.forGen(ctx, realm)
	return set, err
}

// forGen is For with the generation of the set it returns.
func (k *Keys) forGen(ctx context.Context, realm domain.Realm) (domain.KeySet, uint64, error) {
	rk, ok := k.realms[realm]
	if !ok {
		return domain.KeySet{}, 0, fmt.Errorf("no JWKS is configured for realm %q", realm)
	}
	rk.mu.Lock()
	now := k.now()
	fresh := rk.have && now.Sub(rk.lastTry) < k.ttl && rk.lastError == nil
	throttled := !rk.lastTry.IsZero() && now.Sub(rk.lastTry) < k.minRefetch
	if rk.have {
		if !fresh && !throttled {
			k.startLocked(ctx, rk)
		}
		defer rk.mu.Unlock()
		return rk.set, rk.gen, nil
	}
	var done <-chan struct{}
	if rk.inflight != nil || !throttled {
		done = k.startLocked(ctx, rk)
	}
	rk.mu.Unlock()
	if done != nil {
		if err := await(ctx, done); err != nil {
			return domain.KeySet{}, 0, err
		}
	}
	rk.mu.Lock()
	defer rk.mu.Unlock()
	switch {
	case rk.have:
		return rk.set, rk.gen, nil
	case rk.lastError != nil:
		return domain.KeySet{}, 0, fmt.Errorf("the keys of realm %q could not be fetched: %w", realm, rk.lastError)
	}
	return domain.KeySet{}, 0, fmt.Errorf("the keys of realm %q are not available", realm)
}

// Refetch fetches realm's set again because a token named a key id it did not hold. It does so at most
// once per refetch interval, counted from the last fetch of any kind: within it, it reports
// refetched=false and the set it has. A fetch already running is waited for, and is what it returns.
func (k *Keys) Refetch(ctx context.Context, realm domain.Realm) (set domain.KeySet, refetched bool, err error) {
	set, _, refetched, err = k.refetchGen(ctx, realm)
	return set, refetched, err
}

// refetchGen is Refetch with the generation of the set it returns.
func (k *Keys) refetchGen(ctx context.Context, realm domain.Realm) (set domain.KeySet, gen uint64, refetched bool, err error) {
	rk, ok := k.realms[realm]
	if !ok {
		return domain.KeySet{}, 0, false, fmt.Errorf("no JWKS is configured for realm %q", realm)
	}
	rk.mu.Lock()
	var done <-chan struct{}
	switch {
	case rk.inflight != nil:
		done = rk.inflight
	case !rk.lastTry.IsZero() && k.now().Sub(rk.lastTry) < k.minRefetch:
		defer rk.mu.Unlock()
		return rk.set, rk.gen, false, nil
	default:
		done, refetched = k.startLocked(ctx, rk), true
	}
	rk.mu.Unlock()
	if err := await(ctx, done); err != nil {
		return domain.KeySet{}, 0, refetched, err
	}
	rk.mu.Lock()
	defer rk.mu.Unlock()
	if rk.lastError != nil {
		return rk.set, rk.gen, refetched, fmt.Errorf("the keys of realm %q could not be fetched: %w", realm, rk.lastError)
	}
	return rk.set, rk.gen, refetched, nil
}
