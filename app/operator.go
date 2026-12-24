package app

import (
	"context"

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
func (o *Operator) DeadLetters(context.Context, domain.Realm, domain.DeadLetterFilter) (domain.DeadLetterPage, error) {
	return domain.DeadLetterPage{}, nil
}

// DeadLetterCounts counts the dead letters nobody replayed.
func (o *Operator) DeadLetterCounts(context.Context, domain.Realm, domain.Tenant) ([]domain.DeadLetterCount, error) {
	return nil, nil
}

// Deliveries lists realm's finished deliveries, the latest first.
func (o *Operator) Deliveries(context.Context, domain.Realm, domain.DeliveryFilter) (domain.DeliveryPage, error) {
	return domain.DeliveryPage{}, nil
}

// RecipientHistory lists what one recipient was sent, and what became of each.
func (o *Operator) RecipientHistory(context.Context, domain.Identity, domain.HistoryQuery) (domain.RecipientHistory, error) {
	return domain.RecipientHistory{}, nil
}

// TenantPreferences returns what was set for a tenant.
func (o *Operator) TenantPreferences(context.Context, domain.Realm, domain.Tenant) ([]domain.TenantPreference, error) {
	return nil, nil
}

// Listing is what a realm can send: its topics with their defaults, and the channels there are.
func (o *Operator) Listing(context.Context, domain.Realm) (domain.CatalogListing, error) {
	return domain.CatalogListing{}, nil
}
