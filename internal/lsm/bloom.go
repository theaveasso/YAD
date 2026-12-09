package lsm

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
)

type Bloom struct {
	bits      []byte
	bitCount  uint32
	hashCount uint8
}

func NewBloom(expectedKeys int, falsePositiveRate float64) *Bloom {
	expectedKeys = max(expectedKeys, 1)
	bitCount := math.Ceil(-float64(expectedKeys) * math.Log(falsePositiveRate) / (math.Ln2 * math.Ln2))
	hashCount := math.Round(bitCount / float64(expectedKeys) * math.Ln2)
	return &Bloom{bits: make([]byte, (int(bitCount)+7)/8), bitCount: uint32(bitCount), hashCount: uint8(hashCount)}
}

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

func (b *Bloom) Add(key []byte) {
	for _, position := range b.bitPositions(key) {
		b.bits[position/8] |= 1 << (position % 8)
	}
}

func (b *Bloom) MayContain(key []byte) bool {
	for _, position := range b.bitPositions(key) {
		if b.bits[position/8]&(1<<(position%8)) == 0 {
			return false
		}
	}
	return true
}

func (b *Bloom) MarshalBinary() []byte {
	encoded := make([]byte, 5, 5+len(b.bits))
	binary.LittleEndian.PutUint32(encoded[0:4], b.bitCount)
	encoded[4] = b.hashCount
	return append(encoded, b.bits...)
}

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
