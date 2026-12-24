package email_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driven/channel/email"
)

// R-23. Whatever headers and body arrive, a callback verifies only when it is signed with the secret over
// exactly those bytes, inside the tolerance. The check below is made apart from the code it checks.
func FuzzResendVerify(f *testing.F) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(svixSecret, "whsec_"))
	if err != nil {
		f.Fatal(err)
	}
	hook, err := email.NewResendWebhook("aisat", []string{svixSecret}, nil, nil, email.WithWebhookClock(func() time.Time { return svixNow }))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(svixID, svixTimestamp, svixSignature, []byte(svixBody))
	f.Add(svixID, svixTimestamp, "v2,x v1, "+svixSignature, []byte(svixBody))
	f.Add(svixID, svixTimestamp, "v1,!!!", []byte(svixBody))
	f.Add(svixID, svixTimestamp, "v1,AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", []byte(svixBody))
	f.Add(svixID, svixTimestamp, svixSignature, []byte(`{"test": 1}`))
	f.Add(svixID, "9223372036854775807", svixSignature, []byte(svixBody))
	f.Add(svixID, "-9223372036854775808", svixSignature, []byte(svixBody))
	f.Add("", svixTimestamp, svixSignature, []byte(""))

	f.Fuzz(func(t *testing.T, id, stamp, signature string, body []byte) {
		t.Parallel()
		if hook.Verify(hdr("svix-id", id, "svix-timestamp", stamp, "svix-signature", signature), body) != nil {
			return
		}
		seconds, err := strconv.ParseInt(stamp, 10, 64)
		if err != nil || seconds < svixNow.Unix()-300 || seconds > svixNow.Unix()+300 {
			t.Fatalf("verified at the timestamp %q, outside the tolerance", stamp)
		}
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte(id + "." + stamp + "."))
		mac.Write(body)
		want := mac.Sum(nil)
		for _, field := range strings.Fields(signature) {
			if encoded, ok := strings.CutPrefix(field, "v1,"); ok {
				if got, err := base64.StdEncoding.DecodeString(encoded); err == nil && hmac.Equal(got, want) {
					return
				}
			}
		}
		t.Fatalf("verified id %q stamp %q body %q with %q, which signs none of them", id, stamp, body, signature)
	})
}
