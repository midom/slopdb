package mysqlserver

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	"slopdb/db"
	"slopdb/sql"
)

func TestReviewCompressionEnforcesMaxPacketBytesAndIncrementalRead(t *testing.T) {
	// Declare a 16 MiB compressed packet on a 4 KiB limit and verify it is rejected
	// immediately without waiting for payload bytes.
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	cc := newCompressedConnWithLimit(c2, 4096)
	go func() {
		// size = 8192 (> 4096), seq = 0, uncompressed = 0
		hdr := []byte{0x00, 0x20, 0x00, 0x00, 0x00, 0x00, 0x00}
		_, _ = c1.Write(hdr)
	}()
	buf := make([]byte, 16)
	if _, err := cc.Read(buf); err == nil {
		t.Fatalf("expected compressedConn.Read to reject packet exceeding limit")
	}

	// Verify readPacket rejects truncated huge declared frame without allocating 16 MiB.
	var hdr [4]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = 0xfe, 0xff, 0xff, 0
	if _, _, err := readPacket(bytes.NewReader(hdr[:]), 0, 64<<20); err == nil {
		t.Fatalf("expected readPacket to fail on truncated payload")
	}
}

func TestReviewBinaryFloatDoubleConversionAndBinlogJSONDouble(t *testing.T) {
	// C12: floatValue converts ColInteger, ColUnsigned, and ColDecimal accurately.
	if got := floatValue(sql.NewIntValue(42)); got != 42.0 {
		t.Fatalf("floatValue(int 42) = %v, want 42", got)
	}
	if got := floatValue(sql.NewUnsignedValue(99)); got != 99.0 {
		t.Fatalf("floatValue(uint 99) = %v, want 99", got)
	}
	dec, err := sql.NewDecimalValue("12.5")
	if err != nil {
		t.Fatal(err)
	}
	if got := floatValue(dec); got != 12.5 {
		t.Fatalf("floatValue(decimal 12.5) = %v, want 12.5", got)
	}

	// M25: binlogJSON falls back to MySQL binary JSON DOUBLE (type 11) for scientific numbers.
	encoded, err := binlogJSON(`1e100`)
	if err != nil {
		t.Fatalf("binlogJSON(1e100) failed: %v", err)
	}
	if len(encoded) != 9 || encoded[0] != 11 {
		t.Fatalf("binlogJSON(1e100) = %x, want type 11 + 8-byte float64", encoded)
	}
	gotFloat := math.Float64frombits(binary.LittleEndian.Uint64(encoded[1:]))
	if gotFloat != 1e100 {
		t.Fatalf("binlogJSON(1e100) decoded = %g, want 1e100", gotFloat)
	}

	// M25: binlogQueryEvent rejects schema names > 255 bytes.
	if _, err := binlogQueryEvent(strings.Repeat("a", 256), "SELECT 1", 0); err == nil {
		t.Fatalf("expected binlogQueryEvent to reject 256-byte schema name")
	}
}

func TestReviewPasswordWipedNamedLockCapsAndBareSetSession(t *testing.T) {
	database, err := db.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	srv, err := New(database, Config{Username: "admin", Password: "secret-password", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	if srv.config.Password != "" {
		t.Fatalf("expected plaintext Config.Password to be wiped after New")
	}
	if srv.bootstrapPasswordHash == "" {
		t.Fatalf("expected bootstrapPasswordHash to be populated")
	}

	// Verify named lock timeout overflow check rejects near-MaxInt64 durations safely.
	var nl namedLocks
	if _, err := nl.call(context.Background(), 1, "GET_LOCK", []sql.Value{
		sql.NewTextValue("k"),
		sql.NewRealValue(float64(math.MaxInt64) / float64(time.Second)),
	}); err == nil {
		t.Fatalf("expected GET_LOCK to reject overflowing timeout")
	}

	// Verify bare SET SESSION / SET LOCAL returns an error.
	c := &client{server: srv, variables: defaultSessionVariables()}
	if _, handled, err := c.setSessionVariables(sqlTokens("SET SESSION", sql.ParseOptions{})); !handled || err == nil {
		t.Fatalf("expected bare SET SESSION to fail, got handled=%v err=%v", handled, err)
	}
	if _, handled, err := c.setSessionVariables(sqlTokens("SET LOCAL", sql.ParseOptions{})); !handled || err == nil {
		t.Fatalf("expected bare SET LOCAL to fail, got handled=%v err=%v", handled, err)
	}
}

func TestReviewLongDataDecimalAndJSON(t *testing.T) {
	database, err := db.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	sess, err := database.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	stmt, err := sess.Prepare("SELECT ?, ?")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	p := &prepared{
		stmt:  stmt,
		types: []uint16{uint16(typeNewDecimal), uint16(typeJSON)},
		long: map[uint16][]byte{
			0: []byte("123.45"),
			1: []byte(`{"k":1}`),
		},
	}
	// null bitmap (1 byte = 0), new-params-bound-flag (0)
	args, err := decodeBindings(p, []byte{0x00, 0x00})
	if err != nil {
		t.Fatalf("decodeBindings with decimal/json long data: %v", err)
	}
	if v, ok := args[0].(sql.Value); !ok || v.Type != sql.ColDecimal || v.Text != "123.45" {
		t.Fatalf("arg[0] = %#v, want DECIMAL 123.45", args[0])
	}
	if v, ok := args[1].(sql.Value); !ok || v.Type != sql.ColJSON {
		t.Fatalf("arg[1] = %#v, want JSON", args[1])
	}
}
