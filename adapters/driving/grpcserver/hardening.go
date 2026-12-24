package grpcserver

import (
	"context"

	"google.golang.org/grpc"
)

// RecoveryInterceptors are a stub.
func RecoveryInterceptors(func(error)) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			return h(ctx, req)
		},
		func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			return h(srv, ss)
		}
}

// Limits is a stub.
func Limits() []grpc.ServerOption { return nil }
