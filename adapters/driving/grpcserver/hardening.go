package grpcserver

import (
	"context"
	"fmt"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// The limits of one connection to the service.
const (
	// maxStreams bounds what one connection can have in flight, so it cannot hold a goroutine per request
	// without end. A client past it waits for a stream to free.
	maxStreams = 512
	// minPing is the closest a client may ping. A client behind a balancer keeps a connection alive with a
	// ping a minute or so, and gRPC's default of five minutes would end it for that.
	minPing = 30 * time.Second
	// A connection quiet for pingAfter is pinged, and dropped if nothing answers in pingTimeout.
	pingAfter   = time.Minute
	pingTimeout = 20 * time.Second
	// A connection is told to go after maxConnectionAge and closed a grace after, so a long-lived client
	// reconnects now and then and replicas behind one name share the load.
	maxConnectionAge      = 30 * time.Minute
	maxConnectionAgeGrace = time.Minute
)

// Limits are the server options that bound what a connection can do and end one that is dead.
func Limits() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxConcurrentStreams(maxStreams),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: minPing, PermitWithoutStream: true}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time: pingAfter, Timeout: pingTimeout,
			MaxConnectionAge: maxConnectionAge, MaxConnectionAgeGrace: maxConnectionAgeGrace,
		}),
	}
}

// RecoveryInterceptors turn a panic of what they wrap into codes.Internal. grpc-go recovers none, so one
// request would end the process and everything running in it. onPanic is told the method, what was thrown
// and the stack; the caller is told none of it.
func RecoveryInterceptors(onPanic func(error)) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	recovered := func(method string, thrown any) error {
		if onPanic != nil {
			onPanic(fmt.Errorf("grpcserver: %s panicked: %v\n%s", method, thrown, debug.Stack()))
		}
		return status.Error(codes.Internal, "internal error")
	}
	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if thrown := recover(); thrown != nil {
				resp, err = nil, recovered(info.FullMethod, thrown)
			}
		}()
		return h(ctx, req)
	}
	stream := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) (err error) {
		defer func() {
			if thrown := recover(); thrown != nil {
				err = recovered(info.FullMethod, thrown)
			}
		}()
		return h(srv, ss)
	}
	return unary, stream
}
