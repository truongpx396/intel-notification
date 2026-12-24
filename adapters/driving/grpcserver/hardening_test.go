package grpcserver_test

import (
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/truongpx396/intel-notification/adapters/driving/grpcserver"
	notifyv1 "github.com/truongpx396/intel-notification/api/notifyv1"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

type reports struct {
	mu   sync.Mutex
	errs []error
}

func (r *reports) add(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *reports) all() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.errs)
}

// R-07. grpc-go does not recover a handler's panic, so one request would end the process. It is an
// internal error to the caller, which is told nothing of what was said, and a report with its stack.
func TestAPanicInAHandlerIsAnInternalErrorAndTheServerKeepsServing(t *testing.T) {
	t.Parallel()
	var got reports
	unary, stream := grpcserver.RecoveryInterceptors(got.add)
	n := &notifytest.ScriptedNotifier{OnNotify: func(_ context.Context, nt domain.Notification) (domain.Receipt, error) {
		if nt.IdemKey == "boom" {
			panic("secret detail")
		}
		return domain.Receipt{NotificationID: "n1", Applied: true}, nil
	}}
	c := notifyv1.NewNotifierClient(notifytest.NewBufconn(t, grpcserver.New(n).Register,
		grpc.ChainUnaryInterceptor(unary), grpc.ChainStreamInterceptor(stream)))

	_, err := c.Notify(t.Context(), note("boom"))
	if status.Code(err) != codes.Internal || strings.Contains(status.Convert(err).Message(), "secret detail") {
		t.Fatalf("Notify = %v, want Internal and no word of the panic", err)
	}
	if _, err := c.Notify(t.Context(), note("ok")); err != nil {
		t.Fatalf("the call after the panic = %v, want it served", err)
	}
	errs := got.all()
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "secret detail") ||
		!strings.Contains(errs[0].Error(), "/notify.v1.Notifier/Notify") || !strings.Contains(errs[0].Error(), "hardening_test.go") {
		t.Fatalf("reported %v, want one report of the method, the panic and its stack", errs)
	}

	err = stream(nil, nil, &grpc.StreamServerInfo{FullMethod: "/s"}, func(any, grpc.ServerStream) error { panic("in a stream") })
	if status.Code(err) != codes.Internal || len(got.all()) != 2 {
		t.Errorf("the stream interceptor = %v with %d reports, want Internal and a second report", err, len(got.all()))
	}
}

// A connection is allowed a bounded number of streams, told to the client as it connects.
func TestAConnectionIsAllowedABoundedNumberOfStreams(t *testing.T) {
	t.Parallel()
	lis := bufconn.Listen(1 << 16)
	srv := grpc.NewServer(grpcserver.Limits()...)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		<-done
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := lis.DialContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func(c net.Conn) { _ = c.Close() }(conn)
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write([]byte(http2.ClientPreface)); err != nil {
		t.Fatal(err)
	}
	framer := http2.NewFramer(conn, conn)
	written := make(chan error, 1)
	go func() { written <- framer.WriteSettings() }()
	for {
		f, err := framer.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		s, ok := f.(*http2.SettingsFrame)
		if !ok || s.IsAck() {
			continue
		}
		if got, ok := s.Value(http2.SettingMaxConcurrentStreams); !ok || got != 512 {
			t.Errorf("the server allows %d streams (set: %v), want 512", got, ok)
		}
		break
	}
	<-written
}
