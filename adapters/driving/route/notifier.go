// Package route sends a call to the engine that serves it, where one process has several.
package route

import (
	"context"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// Notifier is a ports.Notifier that sends every call to the Notifier Route picks for its context: service
// mode's, where one process serves several realms, each has an engine of its own, and auth.Route picks by
// the realm the caller was bound to.
type Notifier struct {
	Route func(context.Context) (ports.Notifier, error)
}

var _ ports.Notifier = (*Notifier)(nil)

// Notify implements ports.Notifier.
func (n *Notifier) Notify(ctx context.Context, nt domain.Notification) (domain.Receipt, error) {
	e, err := n.Route(ctx)
	if err != nil {
		return domain.Receipt{}, err
	}
	return e.Notify(ctx, nt)
}

// NotifyTx implements ports.Notifier. A service cannot join a caller's transaction.
func (n *Notifier) NotifyTx(context.Context, ports.Tx, domain.Notification) (domain.Receipt, error) {
	return domain.Receipt{}, domain.ErrTxUnsupported
}

// Broadcast implements ports.Notifier.
func (n *Notifier) Broadcast(ctx context.Context, b domain.BroadcastRequest) (domain.BroadcastReceipt, error) {
	e, err := n.Route(ctx)
	if err != nil {
		return domain.BroadcastReceipt{}, err
	}
	return e.Broadcast(ctx, b)
}

// Cancel implements ports.Notifier.
func (n *Notifier) Cancel(ctx context.Context, c domain.CancelRequest) (domain.CancelReceipt, error) {
	e, err := n.Route(ctx)
	if err != nil {
		return domain.CancelReceipt{}, err
	}
	return e.Cancel(ctx, c)
}

// Status implements ports.Notifier.
func (n *Notifier) Status(ctx context.Context, s domain.StatusRequest) (domain.NotificationStatus, error) {
	e, err := n.Route(ctx)
	if err != nil {
		return domain.NotificationStatus{}, err
	}
	return e.Status(ctx, s)
}
