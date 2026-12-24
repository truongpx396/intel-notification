package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// ChannelKind selects a channel implementation. The engine never branches on
// one; it reads the channel's capabilities.
type ChannelKind string

// Every string or hash derived from an identity is defined here, over
// [Canonical], so that no two call sites can derive the same key differently
// (D18). Each function has a frozen test vector.

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// AddressKey is an address's stable identity on one channel:
// hex(sha256(Canonical(channel, normalized)))[:32]. normalized is the channel's
// normalization of the raw value (a lowercased email domain, an E.164 number).
func AddressKey(ch ChannelKind, normalized string) string {
	return sha256Hex(Canonical(string(ch), normalized))[:32]
}

// DeliveryIdemKey is what a channel dedupes on (D25). It is distinct per address
// and per digest, identical across re-drives of one delivery, and distinct
// across realms. digestID is "" for a notification; idemKey is "" for a digest.
func DeliveryIdemKey(id Identity, idemKey, digestID string, ch ChannelKind, addressKey string) string {
	subject := idemKey
	if digestID != "" {
		subject = "digest:" + digestID
	}
	return sha256Hex(Canonical(string(id.Realm), id.Tenant.Kind, id.Tenant.ID,
		id.Recipient.Kind, id.Recipient.ID, subject, string(ch), addressKey))
}

// BroadcastMemberKey derives recipient r's idempotency key from a broadcast's
// key, so a retried broadcast notifies nobody twice (NR-020).
func BroadcastMemberKey(broadcastIdemKey string, r Recipient) string {
	return sha256Hex(Canonical("broadcast", broadcastIdemKey, r.Kind, r.ID))
}

// SuppressionHash keys channel_suppressions. The address itself is never stored,
// so a suppression can outlive the recipient's erasure (D35).
func SuppressionHash(ch ChannelKind, normalized string) []byte {
	sum := sha256.Sum256([]byte(Canonical(string(ch), normalized)))
	return sum[:]
}

// SubjectHash records an erasure without keeping who it was for (D35).
func SubjectHash(id Identity) []byte {
	sum := sha256.Sum256([]byte(id.Canonical()))
	return sum[:]
}

// PreCheckKey is the Redis pre-check key: the durable guard's key space, hashed
// (D18). No hash tag: it is a single-key operation, and tagging by realm would
// put a whole product's traffic on one cluster slot.
func PreCheckKey(id Identity, idemKey string) string {
	return "notify:applied:" + string(id.Realm) + ":" +
		sha256Hex(Canonical(string(id.Realm), id.Tenant.Kind, id.Tenant.ID,
			id.Recipient.Kind, id.Recipient.ID, idemKey))
}

// ContentFingerprint stands for what a notification says, so that a replay of its
// key can be told from the same key used for something else (D68). It is made of the
// topic, title, body, data and payload. What a retry of one event may change is not
// in it: the times, the priority (a topic's default can change between attempts) and
// the attributes (a trace id differs on every one). It is "" when Data cannot be
// encoded, and then nothing is compared.
func ContentFingerprint(n Notification) string {
	data, err := jsonObjectText(n.Data)
	if err != nil {
		return ""
	}
	payload, err := jsonObjectText(n.Payload)
	if err != nil {
		return ""
	}
	return sha256Hex(Canonical("content", string(n.Topic), n.Title, n.Body, data, payload))
}

// jsonObjectText is m as JSON with its keys sorted. A nil map and an empty one are
// both "{}", as both are stored.
func jsonObjectText[V any](m map[string]V) (string, error) {
	if len(m) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(m)
	return string(b), err
}

// PreCheckEntry is what the pre-check remembers under a PreCheckKey: the
// notification the key was accepted as, and the ContentFingerprint of what it said.
func PreCheckEntry(notificationID, fingerprint string) string {
	return notificationID + "|" + fingerprint
}

// ParsePreCheckEntry is the reverse of PreCheckEntry. It splits at the last "|",
// which a fingerprint never holds and a host's own notification id may. An entry
// with none is an id alone, and yields the fingerprint "".
func ParsePreCheckEntry(entry string) (notificationID, fingerprint string) {
	i := strings.LastIndexByte(entry, '|')
	if i < 0 {
		return entry, ""
	}
	return entry[:i], entry[i+1:]
}

// StreamKey is the live nudge channel for one identity (D16). The braces are a
// Redis Cluster hash tag, so sharded pub/sub keeps one recipient on one slot.
func StreamKey(id Identity) string {
	return "notify:inbox:{" + sha256Hex(id.Canonical()) + "}"
}

// QuotaCounterKey is the Redis counter for one budget in one window (D5, D24). The
// braces are a hash tag over the budget, so its hour and its day are on one slot and
// the two are taken in one script; the window's start is in the key, so a window that
// has ended is a key nobody reads again and expires by itself.
func QuotaCounterKey(k QuotaKey, w QuotaWindow, at time.Time) string {
	return "notify:quota:{" + sha256Hex(Canonical(string(k.Realm), k.Tenant.Kind, k.Tenant.ID, string(k.Channel))) + "}:" +
		string(w) + ":" + strconv.FormatInt(w.Start(at).Unix(), 10)
}

// TenantToken is a tenant's token in a bus subject: the first 16 hex characters of
// sha256(canonical(tenant kind, tenant id)). A tenant id is opaque and may hold a '.', '*' or '>', each of
// which would break or wildcard a subject, and a hash cannot. It only routes: the payload carries the whole
// identity (contracts/bus-subjects.md).
func TenantToken(t Tenant) string {
	return sha256Hex(Canonical(t.Kind, t.ID))[:16]
}
