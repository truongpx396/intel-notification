package auth_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/truongpx396/intel-notification/adapters/driving/auth"
	"github.com/truongpx396/intel-notification/domain"
)

// T049a, NR-009, D31. An operator's token administers one realm, and a request names none.

func TestAnOperatorTokenAdministersTheRealmItWasIssuedFor(t *testing.T) {
	t.Parallel()
	ops, err := auth.NewOperators(map[string]domain.Realm{"token-for-alpha": "alpha", "token-for-beta": "beta"})
	if err != nil {
		t.Fatal(err)
	}
	for token, want := range map[string]domain.Realm{"token-for-alpha": "alpha", "token-for-beta": "beta"} {
		r := httptest.NewRequest(http.MethodPost, "/admin/erasure", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		if got, err := ops.Authenticate(r); err != nil || got != want {
			t.Errorf("%s: Authenticate = %q, %v, want %q", token, got, err, want)
		}
	}
	for name, header := range map[string]string{
		"no header": "", "a wrong token": "Bearer nope", "a prefix of a token": "Bearer token-for-alph",
		"a token and more": "Bearer token-for-alpha2", "another scheme": "Basic dG9rZW4tZm9yLWFscGhh", "no scheme": "token-for-alpha", "an empty bearer": "Bearer ",
	} {
		r := httptest.NewRequest(http.MethodPost, "/admin/erasure", nil)
		if header != "" {
			r.Header.Set("Authorization", header)
		}
		if got, err := ops.Authenticate(r); err == nil || got != "" {
			t.Errorf("%s: Authenticate = %q, %v, want a refusal and no realm", name, got, err)
		}
	}
	// A realm in the request is not read.
	r := httptest.NewRequest(http.MethodPost, "/admin/erasure?realm=beta", nil)
	r.Header.Set("Authorization", "Bearer token-for-alpha")
	r.Header.Set("X-Notify-Realm", "beta")
	if got, _ := ops.Authenticate(r); got != "alpha" {
		t.Errorf("Authenticate with a realm in the query and a header = %q, want alpha: the realm is the token's", got)
	}
}

func TestOperatorsRefuseTokensThatCouldNotBeTold(t *testing.T) {
	t.Parallel()
	if _, err := auth.NewOperators(map[string]domain.Realm{"": "alpha"}); err == nil {
		t.Error("an empty token was accepted: it would authenticate a request that sent none")
	}
	if _, err := auth.NewOperators(map[string]domain.Realm{"t": "Not A Realm"}); err == nil {
		t.Error("a token for a realm that is no realm was accepted")
	}
	// No operators at all authenticates no one.
	ops, err := auth.NewOperators(nil)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/admin/x", nil)
	r.Header.Set("Authorization", "Bearer anything")
	if got, err := ops.Authenticate(r); err == nil || got != "" {
		t.Errorf("Authenticate with no tokens configured = %q, %v, want a refusal", got, err)
	}
}
