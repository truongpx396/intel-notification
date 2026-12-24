package natsingest

import (
	"testing"

	"github.com/truongpx396/intel-notification/domain"
)

// R-23. A message on the bus is a producer's bytes. One that is read is a whole notification of the
// tenant its subject names; any other is refused.
func FuzzDecode(f *testing.F) {
	tenant := domain.Tenant{Kind: "workspace", ID: "w1"}
	token := domain.TenantToken(tenant)
	for _, seed := range []string{
		`{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"u1"},"topic":"a","idem_key":"k","title":"t"}`,
		`{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"u1"},"topic":"a","idem_key":"k","data":{"x":{"y":[1,null]}}}`,
		`{"tenant":{"kind":"workspace","id":"w2"},"recipient":{"kind":"user","id":"u1"},"topic":"a","idem_key":"k"}`,
		`{"tenant":{},"recipient":{},"idem_key":""}`, `{}`, `[]`, `null`, ``, `{"deliver_after":"not a time"}`,
		`{"tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"u1"},"topic":"a","idem_key":"k","deliver_before":"0001-01-01T00:00:00Z"}`,
	} {
		f.Add([]byte(seed), token)
	}
	f.Fuzz(func(t *testing.T, data []byte, tenantToken string) {
		t.Parallel()
		n, err := decode(data, tenantToken)
		if err != nil {
			return
		}
		if n.IdemKey == "" || domain.TenantToken(n.Tenant) != tenantToken {
			t.Fatalf("read %+v for the tenant token %q", n, tenantToken)
		}
		if err := n.Validate(); err != nil {
			t.Fatalf("read a notification that does not validate: %v", err)
		}
	})
}
