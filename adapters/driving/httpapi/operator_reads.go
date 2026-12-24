package httpapi

import (
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// The operator's reads (T044b, D70). Each takes the parameters it names and no other: a misspelled filter
// that was ignored would answer with a list that looks filtered and is not, and no request names a realm
// (NR-009).

// params reads a read's query string strictly. A parameter the route does not take, or one given twice, is
// a 400.
func params(w http.ResponseWriter, r *http.Request, names ...string) (url.Values, bool) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "the query string is not well formed")
		return nil, false
	}
	for name, values := range q {
		if !slices.Contains(names, name) {
			writeError(w, http.StatusBadRequest, "this route takes no parameter "+strconv.Quote(name))
			return nil, false
		}
		if len(values) > 1 {
			writeError(w, http.StatusBadRequest, "the parameter "+strconv.Quote(name)+" is given more than once")
			return nil, false
		}
	}
	return q, true
}

func limitOf(w http.ResponseWriter, q url.Values) (int, bool) {
	v := q.Get("limit")
	if v == "" {
		return 0, true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		writeError(w, http.StatusBadRequest, "limit is a number of items, zero or more")
		return 0, false
	}
	return n, true
}

func instantOf(w http.ResponseWriter, q url.Values, name string) (time.Time, bool) {
	v := q.Get(name)
	if v == "" {
		return time.Time{}, true
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		writeError(w, http.StatusBadRequest, name+" is an RFC 3339 time, such as 2026-09-15T12:00:00Z")
		return time.Time{}, false
	}
	return t, true
}

func tenantOf(q url.Values) domain.Tenant {
	return domain.Tenant{Kind: q.Get("tenant_kind"), ID: q.Get("tenant_id")}
}

func recipientOf(q url.Values) domain.Recipient {
	return domain.Recipient{Kind: q.Get("recipient_kind"), ID: q.Get("recipient_id")}
}

// optionalTime omits a time that never happened.
func optionalTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

type deadLetterJSON struct {
	ID             string         `json:"id"`
	Tenant         *tenantJSON    `json:"tenant,omitempty"`
	Recipient      *recipientJSON `json:"recipient,omitempty"`
	Source         string         `json:"source"`
	Reason         string         `json:"reason"`
	Channel        string         `json:"channel,omitempty"`
	Topic          string         `json:"topic,omitempty"`
	Priority       string         `json:"priority,omitempty"`
	NotificationID string         `json:"notification_id,omitempty"`
	Attempts       int            `json:"attempts"`
	LastError      string         `json:"last_error"`
	CreatedAt      time.Time      `json:"created_at"`
	ReplayedAt     *time.Time     `json:"replayed_at,omitempty"`
	DeliverBefore  *time.Time     `json:"deliver_before,omitempty"`
	Replayable     bool           `json:"replayable"`
}

type failuresJSON struct {
	Reason  string `json:"reason"`
	Channel string `json:"channel,omitempty"`
	Count   int    `json:"count"`
}

// deadLetters lists what genuinely failed, newest first. The first page also counts, by reason and
// channel, what nobody has replayed: where an operator starts (docs/operations.md).
func (s *server) deadLetters(w http.ResponseWriter, r *http.Request, realm domain.Realm) {
	q, ok := params(w, r, "tenant_kind", "tenant_id", "channel", "reason", "include_replayed", "limit", "cursor")
	if !ok {
		return
	}
	limit, ok := limitOf(w, q)
	if !ok {
		return
	}
	f := domain.DeadLetterFilter{Tenant: tenantOf(q), Channel: domain.ChannelKind(q.Get("channel")), Reason: q.Get("reason"),
		Limit: limit, Cursor: q.Get("cursor")}
	if v := q.Get("include_replayed"); v != "" {
		all, err := strconv.ParseBool(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "include_replayed is true or false")
			return
		}
		f.IncludeReplayed = all
	}
	page, err := s.d.Reads.DeadLetters(r.Context(), realm, f)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := struct {
		Items      []deadLetterJSON `json:"items"`
		NextCursor string           `json:"next_cursor,omitempty"`
		Counts     *[]failuresJSON  `json:"counts,omitempty"`
	}{Items: make([]deadLetterJSON, len(page.Items)), NextCursor: page.NextCursor}
	for i, d := range page.Items {
		j := deadLetterJSON{ID: d.ID, Source: d.Source, Reason: d.Reason, Channel: string(d.Channel), Topic: string(d.Topic),
			Priority: string(d.Priority), NotificationID: d.NotificationID, Attempts: d.Attempts, LastError: d.LastError,
			CreatedAt: d.CreatedAt, ReplayedAt: optionalTime(d.ReplayedAt), DeliverBefore: optionalTime(d.DeliverBefore),
			Replayable: d.Replayable()}
		if d.Tenant != (domain.Tenant{}) {
			j.Tenant = &tenantJSON{Kind: d.Tenant.Kind, ID: d.Tenant.ID}
		}
		if d.Recipient != (domain.Recipient{}) {
			j.Recipient = &recipientJSON{Kind: d.Recipient.Kind, ID: d.Recipient.ID}
		}
		out.Items[i] = j
	}
	if f.Cursor == "" {
		counts, err := s.d.Reads.DeadLetterCounts(r.Context(), realm, f.Tenant)
		if err != nil {
			s.fail(w, err)
			return
		}
		cs := make([]failuresJSON, len(counts))
		for i, c := range counts {
			cs[i] = failuresJSON{Reason: c.Reason, Channel: string(c.Channel), Count: c.Count}
		}
		out.Counts = &cs
	}
	writeJSON(w, http.StatusOK, out)
}

type deliveryJSON struct {
	ID                 string        `json:"id"`
	NotificationID     string        `json:"notification_id,omitempty"`
	DigestID           string        `json:"digest_id,omitempty"`
	Tenant             tenantJSON    `json:"tenant"`
	Recipient          recipientJSON `json:"recipient"`
	Topic              string        `json:"topic"`
	Channel            string        `json:"channel"`
	Outcome            string        `json:"outcome"`
	Attempts           int           `json:"attempts"`
	Deferrals          int           `json:"deferrals"`
	ProviderMessageID  string        `json:"provider_message_id,omitempty"`
	ProviderStatus     string        `json:"provider_status,omitempty"`
	Detail             string        `json:"detail,omitempty"`
	QuietHoursOverride bool          `json:"quiet_hours_override"`
	CompletedAt        time.Time     `json:"completed_at"`
}

// deliveries lists the delivery history, the latest first.
func (s *server) deliveries(w http.ResponseWriter, r *http.Request, realm domain.Realm) {
	q, ok := params(w, r, "tenant_kind", "tenant_id", "recipient_kind", "recipient_id", "channel", "outcome", "since", "until", "limit", "cursor")
	if !ok {
		return
	}
	limit, ok := limitOf(w, q)
	if !ok {
		return
	}
	since, ok := instantOf(w, q, "since")
	if !ok {
		return
	}
	until, ok := instantOf(w, q, "until")
	if !ok {
		return
	}
	page, err := s.d.Reads.Deliveries(r.Context(), realm, domain.DeliveryFilter{
		Tenant: tenantOf(q), Recipient: recipientOf(q), Channel: domain.ChannelKind(q.Get("channel")),
		Outcome: domain.TerminalOutcome(q.Get("outcome")), Since: since, Until: until, Limit: limit, Cursor: q.Get("cursor"),
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	out := struct {
		Items      []deliveryJSON `json:"items"`
		NextCursor string         `json:"next_cursor,omitempty"`
	}{Items: make([]deliveryJSON, len(page.Items)), NextCursor: page.NextCursor}
	for i, d := range page.Items {
		out.Items[i] = deliveryJSON{ID: d.ID, NotificationID: d.NotificationID, DigestID: d.DigestID,
			Tenant: tenantJSON{Kind: d.Tenant.Kind, ID: d.Tenant.ID}, Recipient: recipientJSON{Kind: d.Recipient.Kind, ID: d.Recipient.ID},
			Topic: string(d.Topic), Channel: string(d.Channel), Outcome: string(d.Outcome), Attempts: d.Attempts, Deferrals: d.Deferrals,
			ProviderMessageID: d.ProviderMessageID, ProviderStatus: d.ProviderStatus, Detail: d.Detail,
			QuietHoursOverride: d.QuietHoursOverride, CompletedAt: d.CompletedAt}
	}
	writeJSON(w, http.StatusOK, out)
}

type sentDeliveryJSON struct {
	Channel        string    `json:"channel"`
	State          string    `json:"state"`
	Attempts       int       `json:"attempts"`
	Detail         string    `json:"detail,omitempty"`
	ProviderStatus string    `json:"provider_status,omitempty"`
	At             time.Time `json:"at"`
	DeadLetterID   string    `json:"dead_letter_id,omitempty"`
}

type sentJSON struct {
	ID           string             `json:"id"`
	Topic        string             `json:"topic"`
	Priority     string             `json:"priority"`
	Title        string             `json:"title"`
	IdemKey      string             `json:"idem_key"`
	InboxVisible bool               `json:"inbox_visible"`
	CreatedAt    time.Time          `json:"created_at"`
	VisibleFrom  time.Time          `json:"visible_from"`
	SeenAt       *time.Time         `json:"seen_at,omitempty"`
	ReadAt       *time.Time         `json:"read_at,omitempty"`
	ArchivedAt   *time.Time         `json:"archived_at,omitempty"`
	CanceledAt   *time.Time         `json:"canceled_at,omitempty"`
	Deliveries   []sentDeliveryJSON `json:"deliveries"`
}

// recipientHistory answers "did they get it?" for one recipient, named in full: what they were sent, newest
// first, and where each delivery stands. It shows a title, so a notification can be recognised, and neither
// its body nor its data.
func (s *server) recipientHistory(w http.ResponseWriter, r *http.Request, realm domain.Realm) {
	q, ok := params(w, r, "tenant_kind", "tenant_id", "recipient_kind", "recipient_id", "topic", "idem_key", "limit", "cursor")
	if !ok {
		return
	}
	limit, ok := limitOf(w, q)
	if !ok {
		return
	}
	id := domain.Identity{Realm: realm, Tenant: tenantOf(q), Recipient: recipientOf(q)}
	if err := id.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "tenant and recipient must each name a kind and an id")
		return
	}
	history, err := s.d.Reads.RecipientHistory(r.Context(), id, domain.HistoryQuery{
		Topic: domain.Topic(q.Get("topic")), IdemKey: q.Get("idem_key"), Limit: limit, Cursor: q.Get("cursor"),
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	out := struct {
		Items      []sentJSON `json:"items"`
		NextCursor string     `json:"next_cursor,omitempty"`
	}{Items: make([]sentJSON, len(history.Items)), NextCursor: history.NextCursor}
	for i, n := range history.Items {
		j := sentJSON{ID: n.ID, Topic: string(n.Topic), Priority: string(n.Priority), Title: n.Title, IdemKey: n.IdemKey,
			InboxVisible: n.InboxVisible, CreatedAt: n.CreatedAt, VisibleFrom: n.VisibleFrom, SeenAt: optionalTime(n.SeenAt),
			ReadAt: optionalTime(n.ReadAt), ArchivedAt: optionalTime(n.ArchivedAt), CanceledAt: optionalTime(n.CanceledAt),
			Deliveries: make([]sentDeliveryJSON, len(n.Deliveries))}
		for k, d := range n.Deliveries {
			j.Deliveries[k] = sentDeliveryJSON{Channel: string(d.Channel), State: d.State, Attempts: d.Attempts, Detail: d.Detail,
				ProviderStatus: d.ProviderStatus, At: d.At, DeadLetterID: d.DeadLetterID}
		}
		out.Items[i] = j
	}
	writeJSON(w, http.StatusOK, out)
}

// tenantDefaults shows what was set for the tenant in the path: the rows PUT stores.
func (s *server) tenantDefaults(w http.ResponseWriter, r *http.Request, realm domain.Realm) {
	if _, ok := params(w, r); !ok {
		return
	}
	rows, err := s.d.Reads.TenantPreferences(r.Context(), realm, domain.Tenant{Kind: r.PathValue("tenant_kind"), ID: r.PathValue("tenant_id")})
	if err != nil {
		s.fail(w, err)
		return
	}
	type row struct {
		Topic   string `json:"topic"`
		Channel string `json:"channel"`
		Enabled bool   `json:"enabled"`
		Locked  bool   `json:"locked"`
	}
	out := struct {
		Preferences []row `json:"preferences"`
	}{Preferences: make([]row, len(rows))}
	for i, p := range rows {
		out.Preferences[i] = row{Topic: string(p.Topic), Channel: string(p.Channel), Enabled: p.Enabled, Locked: p.Locked}
	}
	writeJSON(w, http.StatusOK, out)
}

// listing shows what the operator's realm can send: the forms are drawn from it.
func (s *server) listing(w http.ResponseWriter, r *http.Request, realm domain.Realm) {
	if _, ok := params(w, r); !ok {
		return
	}
	l, err := s.d.Reads.Listing(r.Context(), realm)
	if err != nil {
		s.fail(w, err)
		return
	}
	type topic struct {
		Topic           string   `json:"topic"`
		DefaultChannels []string `json:"default_channels"`
		Fallback        []string `json:"fallback"`
		DefaultPriority string   `json:"default_priority"`
		Essential       bool     `json:"essential"`
	}
	out := struct {
		Realm    string   `json:"realm"`
		Channels []string `json:"channels"`
		Topics   []topic  `json:"topics"`
	}{Realm: string(realm), Channels: names(l.Channels), Topics: make([]topic, len(l.Topics))}
	for i, t := range l.Topics {
		out.Topics[i] = topic{Topic: string(t.Topic), DefaultChannels: names(t.Def.DefaultChannels), Fallback: names(t.Def.Fallback),
			DefaultPriority: string(t.Def.DefaultPriority), Essential: t.Def.Essential}
	}
	writeJSON(w, http.StatusOK, out)
}

// names are channel kinds as strings, an empty list and never null.
func names(kinds []domain.ChannelKind) []string {
	out := make([]string, len(kinds))
	for i, k := range kinds {
		out[i] = string(k)
	}
	return out
}
