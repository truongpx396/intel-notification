package postgres

import (
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// R-23. A cursor comes back from a caller, and one that is read is one the store wrote, byte for byte:
// anything else is refused and never reaches the database.
func FuzzDecodeCursor(f *testing.F) {
	const id = "0199c6f2-6c00-7abc-8def-0123456789ab"
	b64 := base64.RawURLEncoding.EncodeToString
	issued := encodeCursor(time.Date(2026, 10, 13, 12, 0, 0, 123456000, time.UTC), id)
	for _, seed := range []string{
		issued, issued + "\n", "", "!!!", "Zm9vOmJhcg",
		b64([]byte("1789430400000000:" + id)),
		b64([]byte("+1789430400000000:" + id)),
		b64([]byte("01789430400000000:" + id)),
		b64([]byte("-1:" + id)),
		b64([]byte("9223372036854775807:" + id)),
		b64([]byte("1789430400000000:0199C6F2-6C00-7ABC-8DEF-0123456789AB")),
		b64([]byte("1789430400000000:not-a-uuid")),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, cursor string) {
		t.Parallel()
		at, got, err := decodeCursor(cursor)
		if err != nil {
			if !errors.Is(err, domain.ErrInvalidCursor) {
				t.Fatalf("cursor %q: %v, want ErrInvalidCursor", cursor, err)
			}
			return
		}
		if again := encodeCursor(at, got); again != cursor {
			t.Fatalf("cursor %q was read, and the store writes its position as %q", cursor, again)
		}
	})
}
