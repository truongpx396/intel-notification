package domain

import "time"

// What an operator reads (T044b, D70). Each page is newest first and continued by an opaque cursor; each
// filter narrows within one realm, which is never part of a filter: it is the operator's credential's.

// The pages an operator's list returns: DefaultOperatorPage when none is asked for, and never more than
// MaxOperatorPage.
const (
	DefaultOperatorPage = 50
	MaxOperatorPage     = 200
)

// The reasons a delivery or a message is dead-lettered (D12).
const (
	ReasonMaxAttempts = "max_attempts"
	ReasonRejected    = "rejected"
	ReasonPoison      = "poison"
)

// The states a delivery an operator looks at can be in, besides a TerminalOutcome.
const (
	StatePending       = "pending"        // queued, waiting for a worker or its due time
	StateWaitingDigest = "waiting_digest" // folded into a digest window that has not been flushed
)

// DeadLetterFilter narrows the dead letters of a realm. A zero field does not narrow.
type DeadLetterFilter struct {
	Tenant          Tenant
	Channel         ChannelKind
	Reason          string
	IncludeReplayed bool // false: only those nobody has replayed
	Limit           int
	Cursor          string
}

// DeadLetter is one delivery, or one bus message, that genuinely failed. It holds what says what failed
// and why, and nothing of what was to be said, nor the address it was for.
type DeadLetter struct {
	ID             string
	Tenant         Tenant    // zero: a bus message that named none
	Recipient      Recipient // zero: the same
	Source         string    // "outbox" or "bus"
	Reason         string
	Channel        ChannelKind
	Topic          Topic
	Priority       Priority
	NotificationID string
	Attempts       int
	LastError      string
	CreatedAt      time.Time
	ReplayedAt     time.Time // zero: not replayed
	DeliverBefore  time.Time // zero: the delivery has no deadline
}

// Replayable reports whether a replay would enqueue a delivery: it came from the queue, and nobody has
// replayed it.
func (d DeadLetter) Replayable() bool { return d.Source == "outbox" && d.ReplayedAt.IsZero() }

// DeadLetterPage is one page of dead letters.
type DeadLetterPage struct {
	Items      []DeadLetter
	NextCursor string // "" on the last page
}

// DeadLetterCount is how many dead letters nobody has replayed share a reason and a channel.
type DeadLetterCount struct {
	Reason  string
	Channel ChannelKind // "": a bus message has none
	Count   int
}

// DeliveryFilter narrows a realm's delivery history. A zero field does not narrow. Recipient needs Tenant.
type DeliveryFilter struct {
	Tenant    Tenant
	Recipient Recipient
	Channel   ChannelKind
	Outcome   TerminalOutcome
	Since     time.Time // completed at or after
	Until     time.Time // completed before
	Limit     int
	Cursor    string
}

// DeliveryRecord is one finished delivery.
type DeliveryRecord struct {
	ID                 string
	NotificationID     string // "" for a digest's delivery
	DigestID           string
	Tenant             Tenant
	Recipient          Recipient
	Topic              Topic
	Channel            ChannelKind
	Outcome            TerminalOutcome
	Attempts           int
	Deferrals          int
	ProviderMessageID  string
	ProviderStatus     string
	Detail             string
	QuietHoursOverride bool
	CompletedAt        time.Time
}

// DeliveryPage is one page of delivery history.
type DeliveryPage struct {
	Items      []DeliveryRecord
	NextCursor string
}

// HistoryQuery narrows one recipient's notifications.
type HistoryQuery struct {
	Topic   Topic
	IdemKey string // the producer's key: the notification it was accepted under
	Limit   int
	Cursor  string
}

// RecipientDelivery is where one delivery of a notification stands.
type RecipientDelivery struct {
	Channel        ChannelKind
	State          string // StatePending, StateWaitingDigest or a TerminalOutcome
	Attempts       int
	Detail         string // why it ended so, or the last error of one still pending
	ProviderStatus string
	At             time.Time // when it finished; for a pending one, when it is next due
	DeadLetterID   string    // set when it failed and can still be replayed
}

// RecipientNotification is one notification a recipient was sent, and what became of it. It carries the
// title, so it can be recognised, and neither the body nor the data it was rendered from.
type RecipientNotification struct {
	ID           string
	Topic        Topic
	Priority     Priority
	Title        string
	IdemKey      string
	InboxVisible bool
	CreatedAt    time.Time
	VisibleFrom  time.Time
	SeenAt       time.Time
	ReadAt       time.Time
	ArchivedAt   time.Time
	CanceledAt   time.Time
	Deliveries   []RecipientDelivery
}

// RecipientHistory is one page of a recipient's notifications.
type RecipientHistory struct {
	Items      []RecipientNotification
	NextCursor string
}

// TopicListing is one registered topic and its defaults.
type TopicListing struct {
	Topic Topic
	Def   TopicDef
}

// CatalogListing is what a realm can send: its topics, and the channels this service has.
type CatalogListing struct {
	Topics   []TopicListing // by name
	Channels []ChannelKind  // by name
}

// PageSize is the number of items a list returns for a limit that was asked for.
func PageSize(limit int) int {
	switch {
	case limit <= 0:
		return DefaultOperatorPage
	case limit > MaxOperatorPage:
		return MaxOperatorPage
	}
	return limit
}

// Validate reports every rule f breaks, as a *ValidationError, or nil.
func (f DeadLetterFilter) Validate() error {
	var v ValidationError
	optionalTenant(&v, f.Tenant)
	switch f.Reason {
	case "", ReasonMaxAttempts, ReasonRejected, ReasonPoison:
	default:
		v.add("Reason", "is max_attempts, rejected or poison", nil)
	}
	notNegative(&v, f.Limit)
	return v.err()
}

// Validate reports every rule f breaks, as a *ValidationError, or nil.
func (f DeliveryFilter) Validate() error {
	var v ValidationError
	optionalTenant(&v, f.Tenant)
	if f.Recipient != (Recipient{}) {
		if f.Recipient.Kind == "" || f.Recipient.ID == "" {
			v.add("Recipient", "kind and id must both be set", ErrEmptyIdentity)
		}
		if f.Tenant == (Tenant{}) {
			v.add("Tenant", "is required with a recipient: an id means nothing outside its tenant", ErrEmptyIdentity)
		}
	}
	switch f.Outcome {
	case "", OutcomeDelivered, OutcomeSuppressed, OutcomeNoAddress, OutcomeMaxAttempts, OutcomeRejected,
		OutcomeExpired, OutcomeCanceled, OutcomeDroppedQuota, OutcomeFannedOut:
	default:
		v.add("Outcome", "is not an outcome a delivery ends in", nil)
	}
	if !f.Since.IsZero() && !f.Until.IsZero() && !f.Until.After(f.Since) {
		v.add("Until", "must be after Since", nil)
	}
	notNegative(&v, f.Limit)
	return v.err()
}

// Validate reports every rule q breaks, as a *ValidationError, or nil.
func (q HistoryQuery) Validate() error {
	var v ValidationError
	if len(q.IdemKey) > MaxIdemKeyBytes {
		v.add("IdemKey", "is longer than any key that is accepted", nil)
	}
	notNegative(&v, q.Limit)
	return v.err()
}

// optionalTenant refuses half a tenant: it would narrow nothing, or nothing that exists.
func optionalTenant(v *ValidationError, t Tenant) {
	if t != (Tenant{}) && (t.Kind == "" || t.ID == "") {
		v.add("Tenant", "kind and id must both be set, or neither", ErrEmptyIdentity)
	}
}

func notNegative(v *ValidationError, limit int) {
	if limit < 0 {
		v.add("Limit", "cannot be negative", nil)
	}
}
