package storage

import (
	"encoding/binary"
	"fmt"
	"math/bits"
	"sync"
)

const pooledBlockReadBytes = 8 << 10
const pooledLZ4DecodeBytes = 64 << 10
const maxIteratorBlockScratch = 512 << 10

type blockDecodeBuffer []byte

// Cache misses and decoders share size classes, with distinct buffers borrowed
// for encoded input and output. Cache admission copies pooled data before reuse.
var blockBufferPools = [...]sync.Pool{
	{New: func() any { return newBlockDecodeBuffer(8 << 10) }},
	{New: func() any { return newBlockDecodeBuffer(16 << 10) }},
	{New: func() any { return newBlockDecodeBuffer(32 << 10) }},
	{New: func() any { return newBlockDecodeBuffer(64 << 10) }},
	{New: func() any { return newBlockDecodeBuffer(128 << 10) }},
	{New: func() any { return newBlockDecodeBuffer(256 << 10) }},
}

func newBlockDecodeBuffer(size int) *blockDecodeBuffer {
	buffer := make(blockDecodeBuffer, size)
	return &buffer
}

func blockBufferClass(size uint64) int {
	return max(0, bits.Len64(size-1)-13)
}

func borrowBlockBuffer(size uint64) *blockDecodeBuffer {
	if size == 0 || size > 256<<10 {
		return nil
	}
	return blockBufferPools[blockBufferClass(size)].Get().(*blockDecodeBuffer)
}

func putBlockDecodeBuffer(buffer *blockDecodeBuffer) {
	blockBufferPools[blockBufferClass(uint64(len(*buffer)))].Put(buffer)
}

type blockReadScratch struct {
	raw, decoded []byte
}

func growBlockScratch(buffer []byte, size int) []byte {
	if cap(buffer) < size {
		capacity := min(maxIteratorBlockScratch, max(size, 2*cap(buffer)))
		return make([]byte, size, capacity)
	}
	return buffer[:size]
}

func (r *SSTableReader) readBlockBytes(offset, size uint64, scratch *blockReadScratch) ([]byte, *blockDecodeBuffer, error) {
	var counters *blockCacheShard
	if r.blocks != nil {
		counters = r.blocks.shard(blockCacheKey{table: r.cacheID, offset: offset})
		counters.readAttempts.Add(1)
	}
	success := false
	defer func() {
		if counters != nil && !success {
			counters.readErrors.Add(1)
		}
	}()
	if size < 5 || offset > r.fileSize || size > r.fileSize-offset || size > uint64(^uint(0)>>1) {
		return nil, nil, fmt.Errorf("invalid block handle")
	}

	var input *blockDecodeBuffer
	var data []byte
	if scratch != nil && size <= maxIteratorBlockScratch {
		scratch.raw = growBlockScratch(scratch.raw, int(size))
		data = scratch.raw
	} else if input = borrowBlockBuffer(size); input != nil {
		data = (*input)[:size]
		defer func() {
			if input != nil {
				putBlockDecodeBuffer(input)
			}
		}()
	} else {
		data = make([]byte, size)
	}
	n, err := r.file.ReadAt(data, int64(offset))
	if counters != nil {
		counters.readBytes.Add(int64(n))
	}
	if err != nil {
		return nil, nil, err
	}
	tag := data[len(data)-1]
	var output *blockDecodeBuffer
	var destination []byte
	if tag != kNoCompression {
		hint := uint64(pooledBlockReadBytes)
		switch tag {
		case kLZ4BlockCompression:
			hint, _ = binary.Uvarint(data[:len(data)-5])
		case kLZ4Compression:
			hint = pooledLZ4DecodeBytes
		}
		if scratch != nil {
			destination = scratch.decoded
			if hint > uint64(cap(destination)) && hint <= maxIteratorBlockScratch {
				destination = growBlockScratch(destination, int(hint))
			}
		} else {
			output = borrowBlockBuffer(hint)
			if output != nil {
				destination = *output
			}
		}
	}
	block, err := r.readRawBlockInto(data, destination)
	if output != nil && (len(block) == 0 || &block[0] != &(*output)[0]) {
		putBlockDecodeBuffer(output)
		output = nil
	}
	if err != nil {
		return nil, nil, err
	}
	if tag == kNoCompression {
		// Plain blocks alias their encoded input. Transfer the pool lease to
		// the reader instead of copying the page or returning it early.
		output, input = input, nil
	} else {
		if counters != nil {
			counters.decompressedBlocks.Add(1)
		}
		if !r.hasCompressedBlocks.Load() {
			r.hasCompressedBlocks.Store(true)
		}
		if scratch != nil && cap(block) <= maxIteratorBlockScratch {
			scratch.decoded = block[:0]
		}
	}
	success = true
	if counters != nil {
		counters.decodedBytes.Add(int64(len(block)))
	}
	return block, output, nil
}
