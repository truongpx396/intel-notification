package postgres

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"regexp"
	"time"

	"github.com/truongpx396/intel-notification/ports"
)

// uuidPattern is the text of a UUID, of any version. An id a caller sends is checked
// against it before it reaches a uuid parameter.
var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// uuidV7 builds a version 7 UUID (RFC 9562 §5.7): 48 bits of Unix milliseconds,
// the version, and the rest random with the variant bits set. Ids from different
// milliseconds sort by time, which keeps the inbox's primary key (id, created_at)
// appending to the right of its index instead of landing anywhere in it.
// Sub-millisecond time is dropped, not rounded.
//
// It is written here and not taken from google/uuid's NewV7 because that reads the
// wall clock, and these ids are stamped from the injected ports.Clock, which a test
// sets.
func uuidV7(at time.Time, entropy [10]byte) string {
	var b [16]byte
	var ms [8]byte
	binary.BigEndian.PutUint64(ms[:], uint64(at.UnixMilli())) //nolint:gosec // G115: no time before 1970 is minted
	copy(b[:6], ms[2:])
	copy(b[6:], entropy[:])
	b[6] = b[6]&0x0f | 0x70 // version 7
	b[8] = b[8]&0x3f | 0x80 // variant 10
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:])
}

var _ ports.IDSource = uuidSource{}

// uuidSource is the default ports.IDSource: a UUIDv7 stamped from clock.
type uuidSource struct{ clock ports.Clock }

// New implements ports.IDSource.
func (u uuidSource) New() string {
	var entropy [10]byte
	_, _ = rand.Read(entropy[:]) // never fails: the runtime crashes first
	return uuidV7(u.clock.Now(), entropy)
}
