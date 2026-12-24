package main

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/textproto"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driven/channel/email"
	"github.com/truongpx396/intel-notification/adapters/driven/channel/providers"
	"github.com/truongpx396/intel-notification/domain"
)

type noLinks struct{}

func (noLinks) For(context.Context, domain.Delivery) (string, error) {
	return "https://n.example.test/u/1", nil
}

func smtpSpec(config map[string]any, secret string) providers.Spec {
	return providers.Spec{Realm: "aisat", Channel: "email", Provider: "smtp", Config: config, Secret: secret}
}

// R-24. An smtp row with a username and a credential authenticates, and only over TLS. A row that says
// half of that is refused, with a reason and without the credential.
func TestAnSMTPProviderRowThatCannotAuthenticateSafelyIsRefused(t *testing.T) {
	t.Parallel()
	base := map[string]any{"addr": "relay.example.test:587", "from": "n@example.test"}
	with := func(kv map[string]any) map[string]any {
		out := map[string]any{}
		for k, v := range base {
			out[k] = v
		}
		for k, v := range kv {
			out[k] = v
		}
		return out
	}
	factory := providerFactories(noLinks{})["smtp"]
	for _, tc := range []struct {
		name   string
		config map[string]any
		secret string
		want   string // in the refusal; "" for a row that is built
	}{
		{"neither", with(nil), "", ""},
		{"both, with TLS required", with(map[string]any{"username": "u", "require_tls": true}), "hunter2", ""},
		{"a username and no secret", with(map[string]any{"username": "u", "require_tls": true}), "", "secret_ref"},
		{"a secret and no username", with(map[string]any{"require_tls": true}), "hunter2", "username"},
		{"credentials without require_tls", with(map[string]any{"username": "u"}), "hunter2", "require_tls"},
		{"a username that is not text", with(map[string]any{"username": 7, "require_tls": true}), "hunter2", "non-empty string"},
		{"a username that is not text and no secret", with(map[string]any{"username": 7}), "", "non-empty string"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := factory(smtpSpec(tc.config, tc.secret))
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("factory = %v, want a channel", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("factory = %v, want a refusal that says %q", err, tc.want)
			case err != nil && strings.Contains(err.Error(), "hunter2"):
				t.Fatalf("the refusal holds the credential: %v", err)
			}
		})
	}
}

// The channel the row builds signs in to the relay with the row's username and credential, after STARTTLS.
func TestAnSMTPProviderRowSignsInToItsRelayOverTLS(t *testing.T) {
	t.Parallel()
	relay, clientTLS := newAuthRelay(t)
	factory := providerFactories(noLinks{}, email.WithSMTPTLS(clientTLS))["smtp"]
	ch, err := factory(smtpSpec(map[string]any{"addr": relay.addr(), "from": "n@example.test", "username": "mailer", "require_tls": true}, "hunter2"))
	if err != nil {
		t.Fatalf("factory: %v", err)
	}

	res, err := ch.Deliver(t.Context(), domain.Delivery{
		IdemKey: "k1", Channel: "email", Address: domain.Address{Value: "ada@example.com"},
		Content: domain.RenderedContent{Subject: "hello", Body: "<p>hi</p>"},
	})
	if err != nil || res.Outcome != domain.Delivered {
		t.Fatalf("Deliver = %+v, %v, want delivered", res, err)
	}
	// base64 of \0mailer\0hunter2, computed apart from the code: printf '\0mailer\0hunter2' | base64
	if got, want := relay.commands(), "AUTH PLAIN AG1haWxlcgBodW50ZXIy"; !slices.Contains(got, want) {
		t.Errorf("the relay saw %q over TLS, want %q among them", got, want)
	}
}

// authRelay is an SMTP relay that offers STARTTLS and then AUTH PLAIN, and keeps the commands it was sent
// over TLS.
type authRelay struct {
	ln   net.Listener
	conf *tls.Config

	mu     sync.Mutex
	secure []string
}

func newAuthRelay(t *testing.T) (*authRelay, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "relay"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &authRelay{ln: ln, conf: &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12,
	}}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() { r.serve(c) })
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	return r, &tls.Config{RootCAs: pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
}

func (r *authRelay) addr() string { return r.ln.Addr().String() }

func (r *authRelay) commands() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.secure)
}

func (r *authRelay) serve(raw net.Conn) {
	defer func() { _ = raw.Close() }()
	conn, br, secured := raw, bufio.NewReader(raw), false
	say := func(lines ...string) {
		for _, l := range lines {
			_, _ = io.WriteString(conn, l+"\r\n")
		}
	}
	say("220 relay ESMTP")
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		if secured {
			r.mu.Lock()
			r.secure = append(r.secure, line)
			r.mu.Unlock()
		}
		switch verb, _, _ := strings.Cut(strings.ToUpper(line), " "); verb {
		case "EHLO":
			if secured {
				say("250-relay", "250 AUTH PLAIN")
			} else {
				say("250-relay", "250 STARTTLS")
			}
		case "STARTTLS":
			say("220 go ahead")
			tc := tls.Server(raw, r.conf)
			if tc.Handshake() != nil {
				return
			}
			conn, br, secured = tc, bufio.NewReader(tc), true
		case "AUTH":
			say("235 ok")
		case "MAIL", "RCPT":
			say("250 ok")
		case "DATA":
			say("354 go")
			if _, err := textproto.NewReader(br).ReadDotBytes(); err != nil {
				return
			}
			say("250 queued")
		case "QUIT":
			say("221 bye")
			return
		default:
			say("502 no")
		}
	}
}
