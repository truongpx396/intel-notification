package grpcserver

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// MetricsInterceptors count each call on m and time it, under its method and the status it ended with
// (domain.MetricGRPCRequests, domain.MetricGRPCDuration). The method is one of the registered services',
// since a call to any other never reaches an interceptor, so the series stay the service's.
func MetricsInterceptors(m ports.Metrics) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	record := func(method string, start time.Time, err error) {
		if m == nil {
			return
		}
		labels := map[string]string{domain.LabelMethod: method, domain.LabelCode: status.Code(err).String()}
		m.Inc(domain.MetricGRPCRequests, labels)
		if timed, ok := m.(ports.TimedMetrics); ok {
			timed.Observe(domain.MetricGRPCDuration, time.Since(start), labels)
		}
	}
	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := h(ctx, req)
		record(info.FullMethod, start, err)
		return resp, err
	}
	stream := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		start := time.Now()
		err := h(srv, ss)
		record(info.FullMethod, start, err)
		return err
	}
	return unary, stream
}
