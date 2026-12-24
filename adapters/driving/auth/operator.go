package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"

	"github.com/truongpx396/intel-notification/domain"
)

// Operators authenticates an operator of /admin routes by a bearer token, and says which realm it
// administers: the realm of an administrative call is the token's and never a request's (NR-009). A token
// is for local stacks and the e2e suite; production prefers mTLS (docs/security.md).
type Operators struct {
	tokens []operatorToken
}

type operatorToken struct {
	digest [sha256.Size]byte
	realm  domain.Realm
}

// NewOperators returns Operators over the tokens, one realm each. An empty token is refused: it would
// authenticate a request that sent none. A token is the key of the map, so one value cannot administer two
// realms.
func NewOperators(tokens map[string]domain.Realm) (*Operators, error) {
	o := &Operators{}
	for token, realm := range tokens {
		if token == "" {
			return nil, errors.New("auth: an operator token is empty")
		}
		if err := realm.Validate(); err != nil {
			return nil, err
		}
		o.tokens = append(o.tokens, operatorToken{digest: sha256.Sum256([]byte(token)), realm: realm})
	}
	return o, nil
}

// Authenticate is an httpapi.OperatorFunc. Every configured token is compared, and each comparison is
// constant-time over the digests, so how long the answer takes says nothing of how much of a token was
// right.
func (o *Operators) Authenticate(r *http.Request) (domain.Realm, error) {
	presented, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		return "", errBadToken
	}
	digest := sha256.Sum256([]byte(presented))
	var realm domain.Realm
	matched := 0
	for _, t := range o.tokens {
		match := subtle.ConstantTimeCompare(digest[:], t.digest[:])
		matched |= match
		if match == 1 {
			realm = t.realm
		}
	}
	if matched != 1 {
		return "", errBadToken
	}
	return realm, nil
}

// WithRealm returns ctx carrying realm as the realm of the call. The REST operator routes use it, as the
// gRPC interceptors do, so one Route picks the engine of the realm for both.
func WithRealm(ctx context.Context, realm domain.Realm) context.Context {
	return context.WithValue(ctx, realmKey{}, realm)
}
