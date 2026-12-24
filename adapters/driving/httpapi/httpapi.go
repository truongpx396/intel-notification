// Package httpapi is the recipient-facing HTTP surface and the operator's: the inbox, preferences, the
// live stream, one-click unsubscribe, provider callbacks, the operator routes and health
// (contracts/rest-api.md). It is a translation over ports.Inbox, ports.Notifier and ports.Admin: every
// rule a request must meet is the engine's, and the surface adds only what belongs to HTTP, which is
// who is asking, what a status code says, and what is never shown to a caller.
//
// Three rules run through all of it:
//
//   - The caller is the session. No route accepts a recipient, a tenant or a realm as a parameter, a
//     header or a body field (NR-008, NR-009); an operator body that names a realm is refused.
//   - A fault of the engine's own is reported to a handler and shown as "internal error", never as its
//     SQL text.
//   - Authentication failures are an empty 401, and another recipient's notification is a 404, so
//     nothing says whether an id exists.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driving/auth"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// IdentityFunc establishes who is calling, from the request alone: the host's session in library mode,
// a verified recipient token in service mode. Any error is a 401. The route that carries its token in
// the query (the stream, because EventSource cannot set a header) is given the request with that token
// already moved to Authorization, so an IdentityFunc reads one place.
type IdentityFunc func(*http.Request) (domain.Identity, error)

// OperatorFunc authenticates an operator and returns the realm they administer: an operator
// credential, never a recipient token. The realm of an administrative call is this one and never a
// request's (NR-009). Any error is a 401.
type OperatorFunc func(*http.Request) (domain.Realm, error)

// Check is one readiness check: a name that says what failed, and the probe.
type Check struct {
	Name string
	Run  func(context.Context) error
	// Degrades says the surface serves without what the check asks about, so its failure is reported and
	// named in /readyz's answer and never takes the replica out of service (constitution VII: a fast path
	// never holds correctness). It is given half a second.
	Degrades bool
}

// Deps is what the surface is built from. Inbox and Identify are required; every route whose
// dependency is absent is not served.
type Deps struct {
	Inbox ports.Inbox
	// Notifier serves the operator's broadcast. Required with Operator.
	Notifier ports.Notifier
	// Admin serves replay, erasure and tenant defaults. Required with Operator.
	Admin ports.Admin
	// Catalog serves PUT /admin/recipients/addresses, the REST twin of Catalog.PutAddresses. Required with
	// Operator to serve it; nil: it is not.
	Catalog ports.Catalog
	// Reads serves the operator's reads: the dead letters, the delivery history, a recipient's history, a
	// tenant's defaults and the realm's catalog. Nil, or no Operator: none is served.
	Reads ports.OperatorReads
	// Stream serves /notifications/stream; nil: it is not served.
	Stream   ports.StreamSubscriber
	Identify IdentityFunc
	// Operator serves every /admin route; nil: none is served.
	Operator OperatorFunc
	// Webhooks maps "channel/provider" to the callback endpoint behind /webhooks/{channel}/{provider}.
	Webhooks map[string]ports.Webhook
	// Ready are the readiness checks of /readyz; none: always ready.
	Ready []Check
}

// Option configures the surface.
type Option func(*server)

// WithAdminUI serves the admin page at /admin/ui/: static files that call the operator routes with the token
// their user types (D71). It needs Deps.Operator and Deps.Reads. Off unless asked for.
func WithAdminUI() Option { return func(s *server) { s.adminUI = true } }

// WithErrorHandler is given every fault of the engine's own that the surface hides from the caller.
func WithErrorHandler(h func(error)) Option { return func(s *server) { s.onError = h } }

// WithPreferencesURL is where an expired unsubscribe link sends a recipient: the host's settings page.
func WithPreferencesURL(url string) Option { return func(s *server) { s.prefsURL = url } }

// WithMetrics counts each request on m and times it, under its route, method and code
// (domain.MetricHTTPRequests, domain.MetricHTTPDuration).
func WithMetrics(m ports.Metrics) Option { return func(s *server) { s.metrics = m } }

// WithAccessLog writes one line per request to log: its id, method, route pattern, status, duration and
// the realm it acted in. Never its path or query, which hold ids and, on the stream, a token. A health
// probe is logged at debug.
func WithAccessLog(log *slog.Logger) Option { return func(s *server) { s.accessLog = log } }

// WithStreamLimits bounds the live streams this process holds at once, in all and for one recipient: a
// stream keeps a connection for as long as its client likes. Past a recipient's own the answer is 429, and
// past the process's 503, both with Retry-After. A limit that is not positive keeps its default, 10,000 in
// all and 5 for a recipient.
func WithStreamLimits(total, perRecipient int) Option {
	return func(s *server) {
		if total > 0 {
			s.limits.total = total
		}
		if perRecipient > 0 {
			s.limits.perRecipient = perRecipient
		}
	}
}

// WithStreamsUntil ends every live stream once ctx ends, so a server shutting down is not held open by them;
// a client reconnects, to another replica. Nothing else is cancelled: ordinary requests finish.
func WithStreamsUntil(ctx context.Context) Option { return func(s *server) { s.streams = ctx.Done() } }

// WithHeartbeat is how often an idle stream sends a comment, so a proxy that closes silent connections
// does not close it. The default is 25 seconds.
func WithHeartbeat(d time.Duration) Option { return func(s *server) { s.heartbeat = d } }

type server struct {
	d         Deps
	onError   func(error)
	prefsURL  string
	heartbeat time.Duration
	accessLog *slog.Logger    // nil: nothing is logged
	metrics   ports.Metrics   // nil: nothing is counted
	streams   <-chan struct{} // closed when live streams are to end; nil: never
	limits    streamLimits
	adminUI   bool

	depsMu sync.Mutex
	down   map[string]bool // dependencies that only degrade, and whether they failed their last probe
}

const (
	maxJSON         = 1 << 20 // a request's JSON body
	maxWebhook      = 1 << 20 // a provider's callback
	readyTimeout    = 3 * time.Second
	defaultBeat     = 25 * time.Second
	defaultPrefsURL = "/"
)

// The live streams a process holds at once unless WithStreamLimits says otherwise.
const (
	DefaultMaxStreams             = 10_000
	DefaultMaxStreamsPerRecipient = 5
)

// New returns the surface. It names every dependency it needs and is not given.
func New(d Deps, opts ...Option) (http.Handler, error) {
	var missing []string
	if d.Inbox == nil {
		missing = append(missing, "Inbox")
	}
	if d.Identify == nil {
		missing = append(missing, "Identify")
	}
	if d.Operator != nil {
		if d.Notifier == nil {
			missing = append(missing, "Notifier (the operator's broadcast calls it)")
		}
		if d.Admin == nil {
			missing = append(missing, "Admin (replay, erasure and tenant defaults call it)")
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("httpapi: needs Deps.%v", missing)
	}
	s := &server{d: d, onError: func(error) {}, prefsURL: defaultPrefsURL, heartbeat: defaultBeat,
		limits: streamLimits{total: DefaultMaxStreams, perRecipient: DefaultMaxStreamsPerRecipient}}
	for _, o := range opts {
		o(s)
	}
	if s.adminUI {
		if d.Operator == nil {
			missing = append(missing, "Operator (the admin page signs in with an operator token)")
		}
		if d.Reads == nil {
			missing = append(missing, "Reads (the admin page shows what they return)")
		}
		if len(missing) > 0 {
			return nil, fmt.Errorf("httpapi: needs Deps.%v", missing)
		}
	}

	mux := http.NewServeMux()
	// Recipient routes.
	mux.HandleFunc("GET /notifications", s.recipient(s.list))
	mux.HandleFunc("GET /notifications/unread-count", s.recipient(s.unread))
	mux.HandleFunc("POST /notifications/seen", s.recipient(s.seen))
	mux.HandleFunc("POST /notifications/read-all", s.recipient(s.readAll))
	mux.HandleFunc("POST /notifications/{id}/read", s.recipient(s.read))
	mux.HandleFunc("POST /notifications/{id}/archive", s.recipient(s.archive))
	mux.HandleFunc("GET /notifications/preferences", s.recipient(s.preferences))
	mux.HandleFunc("PUT /notifications/preferences", s.recipient(s.setPreferences))
	mux.HandleFunc("GET /notifications/schedule", s.recipient(s.schedule))
	mux.HandleFunc("PUT /notifications/schedule", s.recipient(s.setSchedule))
	if d.Stream != nil {
		mux.HandleFunc("GET /notifications/stream", s.stream)
	}
	// Unsubscribe is reached from a mail client and has no session: the token is the credential.
	mux.HandleFunc("GET /notifications/unsubscribe", s.unsubscribeConfirm)
	mux.HandleFunc("POST /notifications/unsubscribe", s.unsubscribe)
	// Operator routes.
	if d.Operator != nil {
		mux.HandleFunc("POST /admin/notifications/broadcast", s.operator(s.broadcast))
		mux.HandleFunc("POST /admin/notifications/dead-letters/{id}/replay", s.operator(s.replay))
		mux.HandleFunc("POST /admin/erasure", s.operator(s.erase))
		mux.HandleFunc("PUT /admin/tenants/{tenant_kind}/{tenant_id}/preferences", s.operator(s.tenantPreferences))
		if d.Catalog != nil {
			mux.HandleFunc("PUT /admin/recipients/addresses", s.operator(s.putAddresses))
		}
		if d.Reads != nil {
			mux.HandleFunc("GET /admin/notifications/dead-letters", s.operator(s.deadLetters))
			mux.HandleFunc("GET /admin/notifications/deliveries", s.operator(s.deliveries))
			mux.HandleFunc("GET /admin/tenants/{tenant_kind}/{tenant_id}/preferences", s.operator(s.tenantDefaults))
			mux.HandleFunc("GET /admin/recipients/notifications", s.operator(s.recipientHistory))
			mux.HandleFunc("GET /admin/catalog", s.operator(s.listing))
		}
	}
	if s.adminUI {
		s.consoleRoutes(mux)
	}
	if len(d.Webhooks) > 0 {
		mux.HandleFunc("POST /webhooks/{channel}/{provider}", s.webhook)
	}
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.readyz)
	return s.observe(mux), nil
}

// recipient runs h as the session's identity, or answers 401 with an empty body. The identity is what
// the host's session says and nothing in the request is consulted for it.
func (s *server) recipient(h func(http.ResponseWriter, *http.Request, domain.Identity)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := s.identify(w, r)
		if !ok {
			return
		}
		h(w, r, id)
	}
}

func (s *server) identify(w http.ResponseWriter, r *http.Request) (domain.Identity, bool) {
	id, err := s.d.Identify(r)
	if err != nil || id.Validate() != nil {
		unauthorized(w)
		return domain.Identity{}, false
	}
	noteRealm(r.Context(), id.Realm)
	return id, true
}

func (s *server) operator(h func(http.ResponseWriter, *http.Request, domain.Realm)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		realm, err := s.d.Operator(r)
		if err != nil || realm.Validate() != nil {
			unauthorized(w)
			return
		}
		noteRealm(r.Context(), realm)
		// The realm travels with the call, as a gRPC call's does, so a service of several realms routes to
		// the engine of the realm this credential administers and to no other.
		h(w, r.WithContext(auth.WithRealm(r.Context(), realm)), realm)
	}
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	w.WriteHeader(http.StatusUnauthorized)
}

// ------------------------------------------------------------------------------------ responses

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/json; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type errorBody struct {
	Error string `json:"error"`
	// Row is the zero-based row of a list a refusal names, for a route that takes a list of rows.
	Row *int `json:"row,omitempty"`
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorBody{Error: msg})
}

// refusals are the errors that say a request cannot be accepted as it is, with words the caller can
// act on: they are composed from the request and the engine's rules, and carry nothing of the engine's
// own state.
var refusals = []error{
	domain.ErrUnknownTopic, domain.ErrUnknownChannel, domain.ErrPreferenceLocked, domain.ErrMissingIdem,
	domain.ErrTooManyRecipients, domain.ErrAudienceUnsupported, domain.ErrEmptyIdentity,
}

func isRefusal(err error) bool {
	var invalid *domain.ValidationError
	if errors.As(err, &invalid) {
		return true
	}
	for _, r := range refusals {
		if errors.Is(err, r) {
			return true
		}
	}
	return false
}

// fail answers an error from the engine. What the caller can act on is told in the engine's own words;
// what is not (a fault) is reported and shown as one.
func (s *server) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound), errors.Is(err, domain.ErrUnknownDeadLetter):
		// Absent and someone else's are one answer, and it does not repeat the id (NR-008).
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, domain.ErrInvalidCursor):
		writeError(w, http.StatusBadRequest, "the cursor is not one this list issued")
	case errors.Is(err, domain.ErrNotReplayable):
		writeError(w, http.StatusConflict, "this dead letter holds no delivery to replay: the producer must resend it")
	case isRefusal(err):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		w.WriteHeader(http.StatusServiceUnavailable) // the caller is gone or out of time; nobody reads this
	default:
		s.onError(fmt.Errorf("request %s: %w", w.Header().Get(requestIDHeader), err))
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// decode reads one JSON value from the body, strictly: a field the route does not know is an error, so
// a body that names a recipient, a tenant or a realm is refused and not quietly read as the session's.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxJSON)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil {
		if _, trailing := dec.Token(); !errors.Is(trailing, io.EOF) {
			err = errors.New("the body has more than one JSON value")
		}
	}
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "the body is too large")
			return false
		}
		writeError(w, http.StatusBadRequest, "the body is not the JSON this route takes: "+err.Error())
		return false
	}
	return true
}
