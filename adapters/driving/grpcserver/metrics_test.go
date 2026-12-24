package grpcserver_test

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/truongpx396/intel-notification/adapters/driving/grpcserver"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

// R-02: each gRPC call is counted and timed under its method and the status it ended with.
func TestEachCallIsCountedAndTimedByMethodAndCode(t *testing.T) {
	t.Parallel()
	m := notifytest.NewMetrics()
	unary, stream := grpcserver.MetricsInterceptors(m)

	_, _ = unary(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/notify.v1.Notifier/Notify"},
		func(context.Context, any) (any, error) { return nil, status.Error(codes.NotFound, "no topic") })
	_ = stream(nil, nil, &grpc.StreamServerInfo{FullMethod: "/notify.v1.Notifier/NotifyStream"},
		func(any, grpc.ServerStream) error { return nil })

	for _, want := range []map[string]string{
		{domain.LabelMethod: "/notify.v1.Notifier/Notify", domain.LabelCode: "NotFound"},
		{domain.LabelMethod: "/notify.v1.Notifier/NotifyStream", domain.LabelCode: "OK"},
	} {
		if n := m.CountWith(domain.MetricGRPCRequests, want); n != 1 {
			t.Errorf("%d calls counted as %v, want 1", n, want)
		}
	}
	if n := len(m.Observed(domain.MetricGRPCDuration)); n != 2 {
		t.Errorf("%d durations observed, want 2", n)
	}
}
