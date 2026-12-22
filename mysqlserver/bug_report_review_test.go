package mysqlserver

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"testing"
)

// Native MySQL 8.0.46 emits the same suffix when a caller starts after the
// transaction's GTID event. Exclusion takes effect when the GTID is encountered.
func TestBugReportReview9GTIDInteriorResumeControl(t *testing.T) {
	s := startTestServer(t, "tcp", Config{})
	pool := s.open(t, "slopdb", "", "slopdb")
	if _, err := s.server.binlogSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	mustExec(t, pool, `CREATE TABLE t(id INTEGER PRIMARY KEY)`)
	mustExec(t, pool, `INSERT INTO t VALUES(1)`)
	snapshot, err := s.server.binlogSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.entries) == 0 {
		t.Fatal("no changefeed entries")
	}
	entry := snapshot.entries[len(snapshot.entries)-1]
	source, err := hex.DecodeString(snapshot.source)
	if err != nil {
		t.Fatal(err)
	}
	set := binary.LittleEndian.AppendUint64(nil, 1)
	set = append(set, source...)
	set = binary.LittleEndian.AppendUint64(set, 1)
	set = binary.LittleEndian.AppendUint64(set, 1)
	set = binary.LittleEndian.AppendUint64(set, entry.sequence+1)
	positions := []uint32{entry.start}
	for _, event := range readBinlogDump(t, connectRaw(t, s), dumpRequest(binlogFilename(entry.file), entry.start, true)) {
		end := binary.LittleEndian.Uint32(event[13:])
		if end > entry.start && end < entry.end {
			positions = append(positions, end)
		}
	}
	if len(positions) < 2 {
		t.Fatal("missing interior event boundaries")
	}
	for i, pos := range positions {
		request := binary.LittleEndian.AppendUint16([]byte{30}, 1)
		request = binary.LittleEndian.AppendUint32(request, 123)
		file := binlogFilename(entry.file)
		request = binary.LittleEndian.AppendUint32(request, uint32(len(file)))
		request = append(request, file...)
		request = binary.LittleEndian.AppendUint64(request, uint64(pos))
		request = binary.LittleEndian.AppendUint32(request, uint32(len(set)))
		request = append(request, set...)
		var payload []byte
		for _, event := range readBinlogDump(t, connectRaw(t, s), request) {
			switch event[4] {
			case binlogGTID, binlogQuery, binlogTableMap, binlogWriteRows, binlogXID:
				payload = append(payload, event[4])
			}
		}
		want := 0
		if i > 0 {
			want = len(positions) - i
		}
		if len(payload) != want {
			t.Errorf("position=%d: event kinds=%v, want %d suffix events to match native MySQL", pos, payload, want)
		}
		t.Logf("position=%d within [%d,%d): event kinds=%v (native MySQL agrees)", pos, entry.start, entry.end, payload)
	}
}
