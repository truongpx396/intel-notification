package domain_test

import (
	"crypto/ed25519"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// R-23. The parsers that read what a stranger wrote are fuzzed. `go test` runs each over its seeds, and
// `make fuzz` searches beyond them. A failing input is written under testdata/fuzz: commit it, and it is
// a seed from then on. The keys are fixed, so an input found once is found again.

var fuzzNow = time.Date(2026, 10, 13, 0, 0, 0, 0, time.UTC)

func fuzzSigner() signer {
	return signer{"ed1", "EdDSA", ed25519.NewKeyFromSeed([]byte("fuzz-seed-fuzz-seed-fuzz-seed-32"))}
}

func fuzzJWKS(tb testing.TB) []byte {
	tb.Helper()
	pub := fuzzSigner().key.(ed25519.PrivateKey).Public().(ed25519.PublicKey)
	out, err := json.Marshal(map[string]any{"keys": []any{edJWK("ed1", pub)}})
	if err != nil {
		tb.Fatal(err)
	}
	return out
}

// fuzzToken is claims signed with the fuzz key.
func fuzzToken(tb testing.TB, claims map[string]any) string {
	tb.Helper()
	head, err := json.Marshal(map[string]any{"alg": "EdDSA", "kid": "ed1"})
	if err != nil {
		tb.Fatal(err)
	}
	body, err := json.Marshal(claims)
	if err != nil {
		tb.Fatal(err)
	}
	input := b64(head) + "." + b64(body)
	return input + "." + b64(ed25519.Sign(fuzzSigner().key.(ed25519.PrivateKey), []byte(input)))
}

var (
	fuzzRecipientClaims = map[string]any{
		"iss": "alpha", "exp": fuzzNow.Add(10 * time.Minute).Unix(),
		"tenant": map[string]string{"kind": "workspace", "id": "w1"}, "recipient": map[string]string{"kind": "user", "id": "u1"},
	}
	fuzzProducerClaims = map[string]any{"iss": "alpha", "sub": "billing", "exp": fuzzNow.Add(10 * time.Minute).Unix()}
)

// A token that verifies is one the host signed, and says what was signed: whatever is done to its
// spelling, it opens no other inbox and names no other producer.
func FuzzVerifyToken(f *testing.F) {
	keys, err := domain.ParseJWKS(fuzzJWKS(f))
	if err != nil {
		f.Fatal(err)
	}
	recipient, producer := fuzzToken(f, fuzzRecipientClaims), fuzzToken(f, fuzzProducerClaims)
	other := fuzzToken(f, map[string]any{
		"iss": "alpha", "exp": fuzzNow.Add(10 * time.Minute).Unix(),
		"tenant": map[string]string{"kind": "workspace", "id": "w1"}, "recipient": map[string]string{"kind": "user", "id": "u2"},
	})
	forged := other[:strings.LastIndex(other, ".")] + recipient[strings.LastIndex(recipient, "."):]
	for _, seed := range []string{
		recipient, producer, forged, "", ".", "..", "a.b.c",
		strings.Replace(recipient, ".", "\n.", 1), recipient + "\n", recipient + "=",
		b64([]byte(`{"alg":"none","kid":"ed1"}`)) + "." + strings.Split(recipient, ".")[1] + ".AA",
		b64([]byte(`{"alg":"HS256","kid":"ed1"}`)) + "." + strings.Split(recipient, ".")[1] + ".AA",
	} {
		f.Add(seed)
	}
	policy := domain.TokenPolicy{Issuer: "alpha", Now: fuzzNow}
	f.Fuzz(func(t *testing.T, token string) {
		t.Parallel()
		domain.PeekIssuer(token)
		domain.PeekSubject(token)
		if c, err := domain.VerifyRecipientToken(token, keys, policy); err == nil {
			if c.Tenant != (domain.Tenant{Kind: "workspace", ID: "w1"}) || c.Recipient != (domain.Recipient{Kind: "user", ID: "u1"}) {
				t.Fatalf("token %q verified as %+v, which nothing signed", token, c)
			}
			if iss, ok := domain.PeekIssuer(token); !ok || iss != "alpha" {
				t.Fatalf("token %q verified, and PeekIssuer reads %q, %v: the keys would have been chosen otherwise", token, iss, ok)
			}
		}
		if c, err := domain.VerifyProducerToken(token, keys, policy); err == nil && c.Subject != "billing" && c.Subject != "" {
			t.Fatalf("token %q verified as the producer %q, which nothing signed", token, c.Subject)
		}
	})
}

// A key set is read the same way every time, and whatever it holds, a token is judged against it.
func FuzzParseJWKS(f *testing.F) {
	for _, seed := range []string{
		string(fuzzJWKS(f)), `{}`, `{"keys":null}`, `{"keys":[]}`, `{"keys":[{}]}`, `{"keys":[null]}`,
		`{"keys":[{"kty":"RSA","kid":"r","n":"AQAB","e":"AQAB"}]}`,
		`{"keys":[{"kty":"EC","crv":"P-256","kid":"e","x":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","y":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}]}`,
		`{"keys":[{"kty":"oct","kid":"ed1","k":"AAAA"}]}`,
	} {
		f.Add([]byte(seed))
	}
	token := fuzzToken(f, fuzzRecipientClaims)
	f.Fuzz(func(t *testing.T, doc []byte) {
		t.Parallel()
		set, err := domain.ParseJWKS(doc)
		again, err2 := domain.ParseJWKS(doc)
		if (err == nil) != (err2 == nil) || set.Len() != again.Len() {
			t.Fatalf("the same document read twice: %d keys, %v, then %d keys, %v", set.Len(), err, again.Len(), err2)
		}
		if err == nil {
			_, _ = domain.VerifyRecipientToken(token, set, domain.TokenPolicy{Issuer: "alpha", Now: fuzzNow})
		}
	})
}

func fuzzUnsubscriber(tb testing.TB) *domain.UnsubscribeSigner {
	tb.Helper()
	s, err := domain.NewUnsubscribeSigner("k1", map[string][]byte{"k1": []byte("0123456789abcdef0123456789abcdef")}, domain.MinUnsubscribeTTL)
	if err != nil {
		tb.Fatal(err)
	}
	return s
}

// Whatever a host names its tenants and recipients, what is signed comes back as it went in.
func FuzzUnsubscribeRoundTrip(f *testing.F) {
	f.Add("aisat", "workspace", "w1", "user", "u1", "ingestion_complete", "email")
	f.Add("a", "k.k", `i"d`, "<>&", "\x00", "a:b", "é")
	f.Add("a", "workspace", "w\xff", "user", "u1", "t", "email") // not UTF-8: JSON would rewrite it
	signer := fuzzUnsubscriber(f)
	f.Fuzz(func(t *testing.T, realm, tenantKind, tenantID, recipientKind, recipientID, topic, channel string) {
		t.Parallel()
		sc := domain.UnsubscribeScope{
			Identity: domain.Identity{
				Realm:     domain.Realm(realm),
				Tenant:    domain.Tenant{Kind: tenantKind, ID: tenantID},
				Recipient: domain.Recipient{Kind: recipientKind, ID: recipientID},
			},
			Topic:   domain.Topic(topic),
			Channel: domain.ChannelKind(channel),
		}
		token, err := signer.Sign(sc, fuzzNow)
		if err != nil {
			return
		}
		got, err := signer.Verify(token, fuzzNow)
		if err != nil || got != sc {
			t.Fatalf("Verify(Sign(%+v)) = %+v, %v", sc, got, err)
		}
	})
}

// A token that verifies is one the signer made.
func FuzzVerifyUnsubscribe(f *testing.F) {
	signer := fuzzUnsubscriber(f)
	made := domain.UnsubscribeScope{
		Identity: domain.Identity{Realm: "aisat", Tenant: domain.Tenant{Kind: "workspace", ID: "w1"}, Recipient: domain.Recipient{Kind: "user", ID: "u1"}},
		Topic:    "ingestion_complete",
		Channel:  "email",
	}
	token, err := signer.Sign(made, fuzzNow)
	if err != nil {
		f.Fatal(err)
	}
	theirs := made
	theirs.Identity.Recipient.ID = "u2"
	other, err := signer.Sign(theirs, fuzzNow)
	if err != nil {
		f.Fatal(err)
	}
	forged := other[:strings.LastIndex(other, ".")] + token[strings.LastIndex(token, "."):]
	for _, seed := range []string{token, forged, token + "\n", "", "v1", "v1.k1..", "v2.k1.e30.AA", "v1.k2.e30.AA"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		t.Parallel()
		if got, err := signer.Verify(in, fuzzNow); err == nil && got != made {
			t.Fatalf("Verify(%q) = %+v, which nothing signed", in, got)
		}
	})
}

// A template a tenant uploads is refused or kept, and one that is kept renders or says why not: no
// input panics the process that renders it, and none renders past the bound.
func FuzzTemplate(f *testing.F) {
	for _, seed := range []string{
		"", "plain", "{{.name}}", "{{.name", `{{range .items}}{{.}}{{end}}`, `{{printf "%s" .name}}`, `{{printf "%999999999d" 1}}`,
		`{{define "a"}}{{template "a"}}{{end}}{{template "a"}}`, `{{.name | upper | truncate 3}}`, `{{join ", " .items}}`,
		`<a href="{{.name}}">x</a>`, `<script>{{.name}}</script>`, "{{if}}", "{{else}}", `{{with .items}}{{len .}}{{end}}`,
		`{{range $i, $v := .items}}{{index $.items $i}}{{end}}`, `{{default 1 .missing}}`, `{{slice .name 9}}`,
	} {
		f.Add(seed, seed, false)
		f.Add(seed, seed, true)
	}
	f.Fuzz(func(t *testing.T, subject, body string, html bool) {
		t.Parallel()
		format := domain.FormatText
		if html {
			format = domain.FormatHTML
		}
		tpl := domain.Template{Ref: "t", Channel: "email", Locale: "en", Subject: subject, Body: body}
		_ = domain.CheckTemplate(body)
		compiled, err := tpl.Compile(format)
		if err != nil {
			return
		}
		got, err := compiled.Render(domain.RenderRequest{
			Data: map[string]any{"name": "Ada <x>", "items": []any{"a", "b"}}, BodyFormat: format,
		})
		if err == nil && (len(got.Subject) > domain.MaxRenderedBytes || len(got.Body) > domain.MaxRenderedBytes) {
			t.Fatalf("rendered %d and %d bytes, over the bound", len(got.Subject), len(got.Body))
		}
	})
}
