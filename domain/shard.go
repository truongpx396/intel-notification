package domain

import (
	"hash/crc32"
	"math"
)

// Shard is a contention hint for claimers, not a correctness boundary (D11). It
// is computed once, stored on the queue row, and never recomputed, so changing
// the shard count re-maps nothing in flight.
type Shard int16

// MaxShards is the most shards a deployment may have: a shard is an int16 here and a smallint in the
// queue.
const MaxShards = math.MaxInt16

// ShardFor is crc32(identity.Canonical()) mod n. It hashes the recipient within
// its tenant rather than the tenant alone, so the largest tenant is spread across
// every shard instead of confined to one. n < 1 is treated as 1.
func ShardFor(id Identity, n int) Shard {
	n = min(max(n, 1), MaxShards)
	return Shard(crc32.ChecksumIEEE([]byte(id.Canonical())) % uint32(n)) //nolint:gosec // G115: under n, which is at most MaxShards
}
