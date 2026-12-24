package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// Operator implements ports.OperatorStore over one pool: what an operator reads (T044b, D70).
type Operator struct {
	pool *pgxpool.Pool
	settings
}

var _ ports.OperatorStore = (*Operator)(nil)

// NewOperator returns an Operator over pool.
func NewOperator(pool *pgxpool.Pool, opts ...Option) *Operator {
	return &Operator{pool: pool, settings: newSettings(opts)}
}

// DeadLetters implements ports.OperatorStore.
func (o *Operator) DeadLetters(context.Context, domain.Realm, domain.DeadLetterFilter) (domain.DeadLetterPage, error) {
	return domain.DeadLetterPage{}, nil
}

// DeadLetterCounts implements ports.OperatorStore.
func (o *Operator) DeadLetterCounts(context.Context, domain.Realm, domain.Tenant) ([]domain.DeadLetterCount, error) {
	return nil, nil
}

// Deliveries implements ports.OperatorStore.
func (o *Operator) Deliveries(context.Context, domain.Realm, domain.DeliveryFilter) (domain.DeliveryPage, error) {
	return domain.DeliveryPage{}, nil
}

// RecipientHistory implements ports.OperatorStore.
func (o *Operator) RecipientHistory(context.Context, domain.Identity, domain.HistoryQuery) (domain.RecipientHistory, error) {
	return domain.RecipientHistory{}, nil
}

// TenantPreferences implements ports.OperatorStore.
func (o *Operator) TenantPreferences(context.Context, domain.Realm, domain.Tenant) ([]domain.TenantPreference, error) {
	return nil, nil
}
