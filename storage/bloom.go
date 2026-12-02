package storage

import (
	"hash"
	"hash/fnv"
	"math"
)

// The hash-count byte identifies filters using a rotated probe delta.
const bloomRotatedDelta = 0x80

type BloomFilter struct {
	bits       []byte
	numHashes  int
	bitsPerKey int
}

func NewBloomFilter(bitsPerKey int) *BloomFilter {
	k := int(float64(bitsPerKey) * 0.69)
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	return &BloomFilter{numHashes: k, bitsPerKey: bitsPerKey}
}

func bloomKeyHash(key []byte) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for _, b := range key {
		h ^= uint32(b)
		h *= prime32
	}
	return h
}

func (bf *BloomFilter) initialize(n int) uint32 {
	bits := n * bf.bitsPerKey
	if bits < 64 {
		bits = 64
	}
	size := (bits + 7) / 8
	bf.bits = make([]byte, size, size+1)
	bf.bits = append(bf.bits, byte(bf.numHashes|bloomRotatedDelta))
	return uint32(size * 8)
}

func (bf *BloomFilter) addHash(hash, numBits uint32) {
	delta := (hash >> 17) | (hash << 15)
	for j := 0; j < bf.numHashes; j++ {
		bitPos := hash % numBits
		bf.bits[bitPos/8] |= 1 << (bitPos % 8)
		hash += delta
	}
}

func (bf *BloomFilter) Generate(keys [][]byte) []byte {
	numBits := bf.initialize(len(keys))
	for _, key := range keys {
		bf.addHash(bloomKeyHash(key), numBits)
	}
	return bf.bits
}

// Writers retain fixed-size hashes rather than every key's byte slice. This
// generates exactly the same filter, including duplicate-key probe counts.
func (bf *BloomFilter) generateHashes(hashes []uint32) []byte {
	numBits := bf.initialize(len(hashes))
	for _, hash := range hashes {
		bf.addHash(hash, numBits)
	}
	return bf.bits
}

func bloomMayContain(filter []byte, key []byte) bool {
	if len(filter) < 2 {
		return true
	}
	bits := filter[:len(filter)-1]
	// Prevent uint32(len(bits)*8) overflow / div-by-zero on corrupt huge filters.
	if len(bits) >= 1<<29 {
		return true
	}
	tag := int(filter[len(filter)-1])
	k := tag &^ bloomRotatedDelta
	if k > 30 {
		return true
	}

	numBits := uint32(len(bits) * 8)
	hash := bloomKeyHash(key)
	delta := (hash >> 17) | (hash << 15)
	for j := 0; j < k; j++ {
		bitPos := hash % numBits
		if bits[bitPos/8]&(1<<(bitPos%8)) == 0 {
			return false
		}
		hash += delta
	}
	return true
}

func (bf *BloomFilter) MayContain(filter []byte, key []byte) bool {
	return bloomMayContain(filter, key)
}

var _ hash.Hash32 = fnv.New32a()

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

var _ = math.MaxFloat64
