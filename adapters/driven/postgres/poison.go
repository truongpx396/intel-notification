package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

var _ ports.PoisonSink = (*Store)(nil)

// maxPoisonBody bounds the body a poison dead letter keeps, so a producer that publishes garbage in bulk
// cannot turn the dead-letter table into the thing that fills the disk (D8).
const maxPoisonBody = 64 << 10

// recordPoisonSQL parks the message unless it is already parked: a message the bus redelivers while it was
// being given up on is one dead letter. The id is derived from the message's key, so the check needs no
// column of its own.
const recordPoisonSQL = `
INSERT INTO dead_letters (id, realm, source, reason, payload, attempts, last_error, created_at,
                          tenant_kind, tenant_id, recipient_kind, recipient_id)
SELECT $1::uuid, $2, 'bus', 'poison', $3::jsonb, $4, $5, $6, $7, $8, $9, $10
 WHERE NOT EXISTS (SELECT 1 FROM dead_letters WHERE id = $1::uuid)`

// RecordPoison implements ports.PoisonSink. The row has no queue row. It carries the tenant and recipient
// the body names, when it names both, and then keeps the body, as text when it is text and as base64 when
// it is not, cut at maxPoisonBody. A body that names no one cannot be found by an erasure, so only its hash
// and size are kept (D35).
func (s *Store) RecordPoison(ctx context.Context, m domain.PoisonMessage) error {
	if err := m.Realm.Validate(); err != nil {
		return fmt.Errorf("record poison: %w", err)
	}
	if m.Key == "" {
		return fmt.Errorf("record poison: a message with no key could not be told from a redelivery of itself")
	}
	named := m.Tenant.Kind != "" && m.Tenant.ID != "" && m.Recipient.Kind != "" && m.Recipient.ID != ""
	kept := map[string]any{"subject": m.Subject, "key": m.Key}
	var who [4]*string // NULL unless the body names both
	if named {
		body, encoding, truncated := m.Body, "utf8", false
		if len(body) > maxPoisonBody {
			body, truncated = body[:maxPoisonBody], true
		}
		text := string(body)
		if !utf8.Valid(body) || containsNUL(body) {
			text, encoding = base64.StdEncoding.EncodeToString(body), "base64"
		}
		kept["body"], kept["body_encoding"], kept["truncated"] = text, encoding, truncated
		who = [4]*string{&m.Tenant.Kind, &m.Tenant.ID, &m.Recipient.Kind, &m.Recipient.ID}
	} else {
		sum := sha256.Sum256(m.Body)
		kept["body_sha256"], kept["body_size"] = hex.EncodeToString(sum[:]), len(m.Body)
	}
	payload, err := json.Marshal(kept)
	if err != nil {
		return fmt.Errorf("record poison: %w", err)
	}
	sum := sha256.Sum256([]byte(string(m.Realm) + "\x00" + m.Key))
	sum[6], sum[8] = sum[6]&0x0f|0x80, sum[8]&0x3f|0x80 // a version 8 UUID: derived, not random
	id := fmt.Sprintf("%x-%x-%x-%x-%x", sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
	// The check for an earlier parking cannot see one that has not committed, and dead_letters is
	// partitioned by created_at, so no unique index can hold the id alone. Callers parking one message
	// take turns: the second looks after the first has committed.
	if err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, id); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, recordPoisonSQL, id, string(m.Realm), payload, m.Attempts, m.Reason, s.clock.Now(),
			who[0], who[1], who[2], who[3])
		return err
	}); err != nil {
		return fmt.Errorf("record poison: %w", err)
	}
	return nil
}

func containsNUL(b []byte) bool {
	for _, c := range b {
		if c == 0 {
			return true
		}
	}
	return false
}
