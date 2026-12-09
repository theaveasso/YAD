package lsm

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
)

// A bloom filter answers "is this key maybe in the set?" using a few bits
// per key. It can say "maybe" for a key that isn't there (a false positive),
// but it NEVER says "no" for a key that is (no false negatives).
//
// Each SSTable stores one. Before reading a table from disk, Get asks the
// filter: "definitely not here" skips the disk read entirely.
//
//	bits:   0 1 0 0 1 0 1 0 0 0 1 0      Add(key) sets k bits;
//	              ▲     ▲         ▲      MayContain(key) checks the same k bits:
//	              └─ hash positions ─┘   any bit 0 → definitely absent.

// Bloom is a fixed-size bloom filter.
type Bloom struct {
	bits      []byte // bitCount bits, packed 8 per byte
	bitCount  uint32 // m
	hashCount uint8  // k
}

// NewBloom sizes a filter for expectedKeys keys at the target false-positive
// rate (e.g. 0.01 = 1%).
//
// TODO(you) — Task 7, Step 3. Standard sizing:
//
//	bitCount  m = ceil( -n * ln(p) / (ln 2)^2 )      (at least 1)
//	hashCount k = round( m / n * ln 2 )               (at least 1)
//
// n = expectedKeys (treat 0 as 1), p = falsePositiveRate.
// Allocate bits as (m + 7) / 8 bytes.
func NewBloom(expectedKeys int, falsePositiveRate float64) *Bloom {
	_ = math.Ln2 // remove once you use math
	return &Bloom{bits: make([]byte, 1), bitCount: 8, hashCount: 1}
}

// bitPositions returns the k bit indexes for key, using double hashing:
// one FNV-64a hash split into two 32-bit halves, then position i is
// (first + i*second) mod m.
func (b *Bloom) bitPositions(key []byte) []uint32 {
	hasher := fnv.New64a()
	hasher.Write(key)
	fullHash := hasher.Sum64()
	first, second := uint32(fullHash), uint32(fullHash>>32)

	positions := make([]uint32, b.hashCount)
	for index := range positions {
		positions[index] = (first + uint32(index)*second) % b.bitCount
	}
	return positions
}

// Add records key in the filter.
//
// TODO(you) — Task 7, Step 3. For each position from b.bitPositions(key),
// set that bit: byte = position / 8, bit inside the byte = position % 8.
// Setting bit n of a byte: value |= 1 << n
func (b *Bloom) Add(key []byte) {
}

// MayContain reports whether key might be in the filter.
//
// TODO(you) — Task 7, Step 3. For each position, if that bit is 0, return
// false. Checking bit n of a byte: value&(1<<n) != 0
// All bits set → return true.
func (b *Bloom) MayContain(key []byte) bool {
	return false
}

// MarshalBinary encodes the filter: bitCount u32 | hashCount u8 | bits.
func (b *Bloom) MarshalBinary() []byte {
	encoded := make([]byte, 5, 5+len(b.bits))
	binary.LittleEndian.PutUint32(encoded[0:4], b.bitCount)
	encoded[4] = b.hashCount
	return append(encoded, b.bits...)
}

// UnmarshalBloom decodes a filter written by MarshalBinary.
func UnmarshalBloom(data []byte) (*Bloom, error) {
	if len(data) < 5 {
		return nil, errors.New("lsm: bloom filter too short")
	}
	bitCount := binary.LittleEndian.Uint32(data[0:4])
	bits := data[5:]
	if bitCount == 0 || uint32(len(bits)) != (bitCount+7)/8 {
		return nil, errors.New("lsm: bloom filter size mismatch")
	}
	return &Bloom{bits: append([]byte(nil), bits...), bitCount: bitCount, hashCount: data[4]}, nil
}
