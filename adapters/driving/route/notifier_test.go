package route_test

import (
	"context"
	"errors"
	"testing"

	"github.com/truongpx396/intel-notification/adapters/driving/auth"
	"github.com/truongpx396/intel-notification/adapters/driving/route"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
	"github.com/truongpx396/intel-notification/ports"
)

func TestARoutedNotifierSendsEachCallToTheEngineOfTheRealmInItsContext(t *testing.T) {
	t.Parallel()
	engines := map[domain.Realm]*notifytest.ScriptedNotifier{"alpha": {}, "beta": {}}
	n := &route.Notifier{Route: auth.Route(map[domain.Realm]ports.Notifier{"alpha": engines["alpha"], "beta": engines["beta"]})}
	b := domain.BroadcastRequest{Topic: "t", IdemKey: "k"}
	if _, err := n.Broadcast(auth.WithRealm(context.Background(), "beta"), b); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Notify(auth.WithRealm(context.Background(), "alpha"), domain.Notification{IdemKey: "n"}); err != nil {
		t.Fatal(err)
	}
	if len(engines["beta"].Broadcasted()) != 1 || len(engines["alpha"].Broadcasted()) != 0 || len(engines["alpha"].Notified()) != 1 || len(engines["beta"].Notified()) != 0 {
		t.Fatalf("beta broadcasts %d, alpha broadcasts %d, alpha notifies %d, beta notifies %d, want each call in its own realm's engine",
			len(engines["beta"].Broadcasted()), len(engines["alpha"].Broadcasted()), len(engines["alpha"].Notified()), len(engines["beta"].Notified()))
	}
	if _, err := n.Broadcast(context.Background(), b); err == nil {
		t.Error("a call whose context carries no realm was routed: it must be refused, and never served by another realm's engine")
	}
	if _, err := n.NotifyTx(auth.WithRealm(context.Background(), "alpha"), nil, domain.Notification{}); !errors.Is(err, domain.ErrTxUnsupported) {
		t.Errorf("NotifyTx = %v, want ErrTxUnsupported", err)
	}
}
