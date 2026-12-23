package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func TestSSTableWriterReusesBuffersWithoutAliasing(t *testing.T) {
	for _, codec := range []CompressionType{NoCompression, GzipCompression, ZstdCompression, SnappyCompression, LZ4Compression} {
		for _, page := range []int{512, 4096} {
			t.Run(fmt.Sprintf("%s/%d", codec, page), func(t *testing.T) {
				opt := DefaultOptions()
				opt.CompressionType, opt.BlockSize = codec, page
				path := filepath.Join(t.TempDir(), "pages.sst")
				writer, err := NewSSTableWriter(path, opt)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = writer.Close() })
				const count = 256
				keys, values := make([][]byte, count), make([][]byte, count)
				rng := rand.New(rand.NewSource(741))
				var key, value []byte
				for i := 0; i < count; i++ {
					key = append(key[:0], fmt.Sprintf("key:%08d", i)...)
					size := []int{17, 513, 8192, 2048}[i%4]
					if cap(value) < size {
						value = make([]byte, size)
					} else {
						value = value[:size]
					}
					if i%3 == 0 {
						_, _ = rng.Read(value)
					} else {
						for j := range value {
							value[j] = byte(i)
						}
					}
					keys[i], values[i] = bytes.Clone(key), bytes.Clone(value)
					if err = writer.Add(InternalKey{UserKey: key, SeqNum: uint64(i + 1), OpType: kTypeValue}, value); err != nil {
						t.Fatal(err)
					}
					// Callers own these buffers and may reuse them immediately after Add.
					for j := range key {
						key[j] = 0xff
					}
					for j := range value {
						value[j] = 0xff
					}
				}
				meta, err := writer.Finish()
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(meta.Smallest.UserKey, keys[0]) || !bytes.Equal(meta.Largest.UserKey, keys[count-1]) {
					t.Fatalf("aliased key bounds: %+v", meta)
				}
				if err = writer.Close(); err != nil {
					t.Fatal(err)
				}
				reader, err := OpenSSTable(path)
				if err != nil {
					t.Fatal(err)
				}
				defer reader.Close()
				it := reader.NewIterator()
				defer it.Close()
				for i := 0; i < count; i++ {
					if !it.Valid() || !bytes.Equal(it.Key().UserKey, keys[i]) || !bytes.Equal(it.Value(), values[i]) {
						t.Fatalf("row %d differs: %v", i, it.Err())
					}
					it.Next()
					got, found, err := reader.Get(keys[i])
					if err != nil || !found || !bytes.Equal(got, values[i]) {
						t.Fatalf("point read %d: found=%v err=%v", i, found, err)
					}
				}
				if it.Valid() || it.Err() != nil {
					t.Fatalf("iterator tail: %v", it.Err())
				}
			})
		}
	}
}

func TestBloomPrehashedEncodingCompatibility(t *testing.T) {
	keys := [][]byte{nil, {}, []byte("alpha"), []byte("beta"), []byte("alpha"), {0, 255, 1}}
	hashes := make([]uint32, len(keys))
	for i, key := range keys {
		hashes[i] = bloomKeyHash(key)
	}
	// Existing rotated-delta FNV-1a format; duplicate and empty keys count toward
	// the bit-array length. Changing representation must preserve these bytes.
	expected := []byte{0xb2, 0x89, 0x48, 0x00, 0x02, 0x88, 0x29, 0xa4, 0x86}
	filter := NewBloomFilter(10)
	direct := filter.Generate(keys)
	if !bytes.Equal(direct, expected) {
		t.Fatalf("filter encoding changed: %x", direct)
	}
	if got := filter.generateHashes(hashes); !bytes.Equal(got, expected) {
		t.Fatalf("prehashed encoding changed: %x", got)
	}
	for _, key := range keys {
		if !filter.MayContain(expected, key) {
			t.Fatalf("false negative for %x", key)
		}
	}
}

// Write a v4 frame block using the old writer settings and the same SSTable
// trailer. The ordinary Finish path writes the index, metadata and footer.
func writeLegacyLZ4TestBlock(t *testing.T, w *SSTableWriter) {
	t.Helper()
	var frame bytes.Buffer
	encoder := lz4.NewWriter(&frame)
	if err := encoder.Apply(lz4.BlockSizeOption(lz4.Block64Kb), lz4.ConcurrencyOption(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := encoder.Write(w.curBlock.finishRaw()); err != nil {
		t.Fatal(err)
	}
	if err := encoder.Close(); err != nil {
		t.Fatal(err)
	}
	block := lz4TestSSTableBlock(frame.Bytes(), kLZ4Compression)
	handle := BlockHandle{Offset: w.offset, Size: uint64(len(block))}
	if _, err := w.writer.Write(block); err != nil {
		t.Fatal(err)
	}
	w.offset += handle.Size
	w.dataBlocks = append(w.dataBlocks, handle)
	w.indexBlock.Add(bytes.Clone(w.prevKey), EncodeBlockHandle(handle))
	w.curBlock.reset()
}

func lz4TestSSTableBlock(payload []byte, codec byte) []byte {
	block := binary.LittleEndian.AppendUint32(bytes.Clone(payload), crc32.ChecksumIEEE(payload))
	return append(block, codec)
}

func TestSSTableLZ4BlockFormats(t *testing.T) {
	options := DefaultOptions()
	options.CompressionType = LZ4Compression
	options.PageSize = 32 << 10
	path := filepath.Join(t.TempDir(), "mixed.sst")
	w, err := NewSSTableWriter(path, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	values := [][]byte{bytes.Repeat([]byte("text"), 9<<10), make([]byte, 34<<10), bytes.Repeat([]byte("frame"), 4000)}
	_, _ = rand.New(rand.NewSource(21)).Read(values[1])
	keys := [][]byte{[]byte("new"), []byte("raw"), []byte("v4")}
	for i, key := range keys {
		if err := w.Add(InternalKey{UserKey: key, SeqNum: 1, OpType: kTypeValue}, values[i]); err != nil {
			t.Fatal(err)
		}
	}
	writeLegacyLZ4TestBlock(t, w)
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := OpenSSTable(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	tags := []byte{kLZ4BlockCompression, kNoCompression, kLZ4Compression}
	if len(w.dataBlocks) != len(tags) {
		t.Fatalf("table has %d blocks, want %d", len(w.dataBlocks), len(tags))
	}
	for i, handle := range w.dataBlocks {
		var tag [1]byte
		if _, err := r.file.ReadAt(tag[:], int64(handle.Offset+handle.Size-1)); err != nil || tag[0] != tags[i] {
			t.Fatalf("block %d: tag %d, want %d (%v)", i, tag[0], tags[i], err)
		}
		value, found, err := r.Get(keys[i])
		if err != nil || !found || !bytes.Equal(value, values[i]) {
			t.Fatalf("block %d: point read found=%v err=%v", i, found, err)
		}
	}
	first := w.dataBlocks[0]
	block, err := r.loadBlockReaderMode(first.Offset, first.Size, false)
	if err != nil {
		t.Fatal(err)
	}
	reused := block.decodeBuffer != nil && len(*block.decodeBuffer) == pooledLZ4DecodeBytes
	block.release()
	if !reused {
		t.Fatal("32 KiB LZ4 page did not use pooled decode scratch")
	}
	it := r.NewIterator()
	defer it.Close()
	var saved []byte
	for i, key := range keys {
		if !it.Valid() || !bytes.Equal(it.Key().UserKey, key) || !bytes.Equal(it.Value(), values[i]) {
			t.Fatalf("iterator block %d: %v", i, it.Err())
		}
		if i == 0 {
			saved = it.Value()
		}
		it.Next()
	}
	if it.Valid() || it.Err() != nil || !bytes.Equal(saved, values[0]) {
		t.Fatalf("iterator tail or retained value differs: %v", it.Err())
	}
}

func TestSSTableLZ4RawDecodeBoundsAndReuse(t *testing.T) {
	raw := bytes.Repeat([]byte("0123456789abcdef"), 2048)
	compressor := new(lz4.Compressor)
	scratch := make([]byte, len(raw))
	destination := make([]byte, len(raw))
	payload := encodeLZ4RawBlock(compressor, raw, scratch)
	header := binary.AppendUvarint(nil, uint64(len(raw)))
	if len(payload) == 0 || !bytes.HasPrefix(payload, header) {
		t.Fatal("missing compressed payload or length header")
	}
	r := new(SSTableReader)
	encoded := lz4TestSSTableBlock(payload, kLZ4BlockCompression)
	decoded, err := r.readRawBlockInto(encoded, destination[:0])
	if err != nil || !bytes.Equal(decoded, raw) || &decoded[0] != &destination[0] {
		t.Fatal("decoding did not reuse the destination", err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		compressed := encodeLZ4RawBlock(compressor, raw, scratch)
		if _, err := decodeLZ4RawBlockInto(compressed, destination[:0]); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm raw LZ4 codec allocated %g times", allocs)
	}
	invalid := [][]byte{
		nil,
		{0x80},
		binary.AppendUvarint(nil, uint64(MaxPageSize)+1),
		append(binary.AppendUvarint(nil, uint64(MaxPageSize)+1), 0),
		{0, 1},
		header,
		append(binary.AppendUvarint(nil, uint64(len(raw)+1)), payload[len(header):]...),
		payload[:len(payload)-3],
	}
	for i, corrupt := range invalid {
		if _, err := r.readRawBlockInto(lz4TestSSTableBlock(corrupt, kLZ4BlockCompression), destination); err == nil {
			t.Fatalf("accepted malformed LZ4 payload %d", i)
		}
	}
	encoded[0] ^= 1
	if _, err := r.readRawBlockInto(encoded, destination); err == nil {
		t.Fatal("accepted damaged payload with stale SSTable CRC")
	}
}

func BenchmarkSSTableLZ4BlockWriteRead(b *testing.B) {
	const size = 32 << 10
	raw := make([]byte, size)
	rng := rand.New(rand.NewSource(42))
	// Combine repeated text and high-entropy fields, as on a data page.
	for off := 0; off < len(raw); off += 256 {
		chunk := raw[off : off+256]
		copy(chunk, bytes.Repeat([]byte("A compact data page with repeated text. "), 8))
		_, _ = rng.Read(chunk[160:])
	}
	b.Run("raw/write", func(b *testing.B) {
		compressor := new(lz4.Compressor)
		destination := make([]byte, size)
		b.SetBytes(size)
		b.ReportAllocs()
		for b.Loop() {
			if len(encodeLZ4RawBlock(compressor, raw, destination)) == 0 {
				b.Fatal("fixture is not compressible")
			}
		}
	})
	b.Run("raw/read", func(b *testing.B) {
		payload := encodeLZ4RawBlock(new(lz4.Compressor), raw, nil)
		destination := make([]byte, size)
		b.SetBytes(size)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := decodeLZ4RawBlockInto(payload, destination); err != nil {
				b.Fatal(err)
			}
		}
	})
	frameWriter := func(b *testing.B) *lz4.Writer {
		writer := lz4.NewWriter(nil)
		if err := writer.Apply(lz4.BlockSizeOption(lz4.Block64Kb), lz4.ConcurrencyOption(1)); err != nil {
			b.Fatal(err)
		}
		return writer
	}
	writeFrame := func(b *testing.B, writer *lz4.Writer) []byte {
		var compressed bytes.Buffer
		writer.Reset(&compressed)
		if _, err := writer.Write(raw); err != nil {
			b.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			b.Fatal(err)
		}
		return compressed.Bytes()
	}
	b.Run("frame/write", func(b *testing.B) {
		writer := frameWriter(b)
		b.SetBytes(size)
		b.ReportAllocs()
		for b.Loop() {
			writeFrame(b, writer)
		}
	})
	b.Run("frame/read", func(b *testing.B) {
		payload := writeFrame(b, frameWriter(b))
		reader := lz4.NewReader(nil)
		b.SetBytes(size)
		b.ReportAllocs()
		for b.Loop() {
			reader.Reset(bytes.NewReader(payload))
			if out, err := io.ReadAll(reader); err != nil || len(out) != size {
				b.Fatal("invalid frame", err)
			}
		}
	})
}

func TestSSTableIteratorReusesLargeReadBuffers(t *testing.T) {
	options := DefaultOptions()
	options.CompressionType = LZ4Compression
	options.BlockSize = 1 << 20
	path := filepath.Join(t.TempDir(), "scratch.sst")
	writer, err := NewSSTableWriter(path, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	values := [][]byte{make([]byte, 160<<10), make([]byte, 144<<10), make([]byte, 600<<10)}
	rng := rand.New(rand.NewSource(851))
	for i := range values {
		entropy := 48 << 10
		if i == 2 {
			entropy = len(values[i])
		}
		_, _ = rng.Read(values[i][:entropy])
		if err = writer.Add(InternalKey{UserKey: []byte{byte('a' + i)}, SeqNum: 1, OpType: kTypeValue}, values[i]); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			writeLegacyLZ4TestBlock(t, writer)
		} else if err = writer.flushBlock(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = writer.Finish(); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenSSTable(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	it := reader.newIterator(true, false, true)
	defer it.Close()
	saved := it.Value()
	first, second := writer.dataBlocks[0], writer.dataBlocks[1]
	if first.Size <= 32<<10 || second.Size <= 32<<10 {
		t.Fatal("expected large encoded blocks in both formats")
	}
	it.Next()
	if !it.Valid() || !bytes.Equal(it.Value(), values[1]) {
		t.Fatalf("legacy block: %v", it.Err())
	}
	if len(it.scratch.raw) == 0 || cap(it.scratch.decoded) < len(values[0]) {
		t.Fatal("large scratch buffers were not retained")
	}
	var scratch blockReadScratch
	read := func() {
		for _, handle := range []BlockHandle{first, second} {
			block, lease, err := reader.readBlockBytes(handle.Offset, handle.Size, &scratch)
			if err != nil || lease != nil || len(block) <= 128<<10 {
				t.Fatalf("read: size %d, leased %v, %v", len(block), lease != nil, err)
			}
		}
	}
	// A legacy frame can allocate small Reader/Buffer wrappers, but both
	// formats must reuse the actual large data slices.
	read()
	input, output := &scratch.raw[0], &scratch.decoded[:1][0]
	read()
	if &scratch.raw[0] != input || &scratch.decoded[:1][0] != output {
		t.Fatal("reading large blocks allocated new backing buffers")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		block, lease, err := reader.readBlockBytes(first.Offset, first.Size, &scratch)
		if err != nil || lease != nil || len(block) <= 128<<10 {
			t.Fatal("raw LZ4 block read failed", err)
		}
	}); allocs != 0 {
		t.Fatalf("warmed raw LZ4 read allocated %g times", allocs)
	}
	it.SeekToLast()
	if !it.Valid() || !bytes.Equal(it.Value(), values[2]) {
		t.Fatalf("outlier block: %v", it.Err())
	}
	if cap(it.scratch.raw) > maxIteratorBlockScratch || cap(it.scratch.decoded) > maxIteratorBlockScratch {
		t.Fatal("iterator retained outlier")
	}
	if !bytes.Equal(saved, values[0]) {
		t.Fatal("iterator reused caller-owned Value bytes")
	}
}
