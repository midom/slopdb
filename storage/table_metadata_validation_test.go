package storage

import (
	"hash/crc32"
	"testing"
)

func TestSSTableMetadataRejectsInvalidInternalBounds(t *testing.T) {
	for _, bounds := range [][2]InternalKey{
		{{UserKey: []byte("same"), SeqNum: 1, OpType: kTypeValue}, {UserKey: []byte("same"), SeqNum: 2, OpType: kTypeValue}},
		{{UserKey: []byte("a"), SeqNum: 1, OpType: 255}, {UserKey: []byte("z"), SeqNum: 1, OpType: kTypeValue}},
	} {
		reader := &SSTableReader{filterData: []byte{1}}
		metadata := encodeTableMetadata(2, crc32.ChecksumIEEE(reader.filterData), bounds[0], bounds[1], nil)
		if err := reader.decodeTableMetadata(metadata); err == nil {
			t.Fatal("malformed SSTable bounds were trusted", bounds)
		}
	}
}
