package app

import (
	"context"
	"errors"
	"fmt"
	"slices"

	notify "github.com/truongpx396/intel-notification"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// Operator is what an operator looks at: ports.OperatorReads over the operator's store and the catalog's
// reads (T044b, D70). It refuses a question that cannot mean what it says before the store is asked, and
// changes nothing.
type Operator struct {
	store    ports.OperatorStore
	topics   ports.TopicRegistry
	channels ports.ChannelRegistry
}

var _ ports.OperatorReads = (*Operator)(nil)

// NewOperator returns an Operator for cfg over d. It refuses a configuration that does not validate, and
// names every port it needs and d leaves nil.
func NewOperator(cfg notify.Config, d Deps) (*Operator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	var g gaps
	g.need("Channels", d.Channels == nil)
	g.need("OperatorStore", d.OperatorStore == nil)
	g.need("Topics", d.Topics == nil)
	if err := g.err("Operator"); err != nil {
		return nil, err
	}
	return &Operator{store: d.OperatorStore, topics: d.Topics, channels: d.Channels}, nil
}

// DeadLetters lists realm's dead letters, newest first.
func (o *Operator) DeadLetters(ctx context.Context, realm domain.Realm, f domain.DeadLetterFilter) (domain.DeadLetterPage, error) {
	if err := askable(realm, f.Validate()); err != nil {
		return domain.DeadLetterPage{}, fmt.Errorf("list dead letters: %w", err)
	}
	f.Limit = domain.PageSize(f.Limit)
	return o.store.DeadLetters(ctx, realm, f)
}

// DeadLetterCounts counts the dead letters nobody replayed, of one tenant or of them all.
func (o *Operator) DeadLetterCounts(ctx context.Context, realm domain.Realm, t domain.Tenant) ([]domain.DeadLetterCount, error) {
	if err := askable(realm, domain.DeadLetterFilter{Tenant: t}.Validate()); err != nil {
		return nil, fmt.Errorf("count dead letters: %w", err)
	}
	return o.store.DeadLetterCounts(ctx, realm, t)
}

// Deliveries lists realm's finished deliveries, the latest first.
func (o *Operator) Deliveries(ctx context.Context, realm domain.Realm, f domain.DeliveryFilter) (domain.DeliveryPage, error) {
	if err := askable(realm, f.Validate()); err != nil {
		return domain.DeliveryPage{}, fmt.Errorf("list deliveries: %w", err)
	}
	f.Limit = domain.PageSize(f.Limit)
	return o.store.Deliveries(ctx, realm, f)
}

// RecipientHistory lists what one recipient was sent, and what became of each.
func (o *Operator) RecipientHistory(ctx context.Context, id domain.Identity, q domain.HistoryQuery) (domain.RecipientHistory, error) {
	whole := id.Validate()
	if whole != nil {
		whole = invalid("Recipient", "a tenant and a recipient, each with a kind and an id", whole)
	}
	if err := errors.Join(whole, q.Validate()); err != nil {
		return domain.RecipientHistory{}, fmt.Errorf("recipient history: %w", err)
	}
	q.Limit = domain.PageSize(q.Limit)
	return o.store.RecipientHistory(ctx, id, q)
}

// TenantPreferences returns what was set for a tenant, which is nothing until an operator sets it.
func (o *Operator) TenantPreferences(ctx context.Context, realm domain.Realm, t domain.Tenant) ([]domain.TenantPreference, error) {
	var named error
	if t.Kind == "" || t.ID == "" {
		named = invalid("Tenant", "kind and id must both be set", domain.ErrEmptyIdentity)
	}
	if err := askable(realm, named); err != nil {
		return nil, fmt.Errorf("tenant preferences: %w", err)
	}
	return o.store.TenantPreferences(ctx, realm, t)
}

// Listing is what a realm can send: its topics with their defaults, and the channels there are.
func (o *Operator) Listing(ctx context.Context, realm domain.Realm) (domain.CatalogListing, error) {
	if err := askable(realm, nil); err != nil {
		return domain.CatalogListing{}, fmt.Errorf("catalog listing: %w", err)
	}
	topics, err := o.topics.List(ctx, realm)
	if err != nil {
		return domain.CatalogListing{}, fmt.Errorf("catalog listing: %w", err)
	}
	out := domain.CatalogListing{Channels: slices.Sorted(slices.Values(o.channels.Kinds()))}
	for _, topic := range topics {
		def, found, err := o.topics.Lookup(ctx, realm, topic)
		if err != nil {
			return domain.CatalogListing{}, fmt.Errorf("catalog listing: %w", err)
		}
		if found { // one removed between the two reads is not listed
			out.Topics = append(out.Topics, domain.TopicListing{Topic: topic, Def: def})
		}
	}
	return out, nil
}

// askable is the error of a question about realm: that the realm is none, or what else is wrong with it.
func askable(realm domain.Realm, rest error) error {
	if err := realm.Validate(); err != nil {
		return errors.Join(invalid("Realm", err.Error(), nil), rest)
	}
	return rest
}

func invalid(field, message string, sentinel error) error {
	return &domain.ValidationError{Problems: []domain.Problem{{Field: field, Message: message, Err: sentinel}}}
}
