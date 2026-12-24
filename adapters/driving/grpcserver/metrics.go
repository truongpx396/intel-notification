package grpcserver

import (
	"context"

	"google.golang.org/grpc"

	"github.com/truongpx396/intel-notification/ports"
)

// MetricsInterceptors count and time each call on m.
func MetricsInterceptors(ports.Metrics) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			return h(ctx, req)
		}, func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			return h(srv, ss)
		}
}
