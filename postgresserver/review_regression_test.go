package postgresserver

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"slopdb/db"
	"slopdb/sql"
)

func TestReviewReadBodyIncrementalAndPacketQueue(t *testing.T) {
	// Declared 10 MiB packet with no payload must fail without allocating 10 MiB.
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 10<<20)
	if _, err := readBody(bytes.NewReader(hdr[:]), 64<<20); err == nil {
		t.Fatalf("expected readBody to fail on truncated payload")
	}

	// Verify packetQueue buffers pipelined packets without blocking push.
	q := newPacketQueue(64, 1<<20)
	ctx := context.Background()
	for i := 0; i < 16; i++ {
		if !q.push(ctx, frontendPacket{kind: 'S', body: []byte("ok")}) {
			t.Fatalf("push %d failed", i)
		}
	}
	for i := 0; i < 16; i++ {
		pkt, ok := q.pop(ctx)
		if !ok || pkt.kind != 'S' {
			t.Fatalf("pop %d = (%+v, %v)", i, pkt, ok)
		}
	}
	q.close()
	if _, ok := q.pop(ctx); ok {
		t.Fatalf("expected closed empty queue pop to return false")
	}
}

func TestReviewCopyForceOptionsCaseInsensitiveAndQueryValidation(t *testing.T) {
	database, err := db.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	srv, err := New(database, Config{Username: "slopdb", Database: "slopdb"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	sess, err := database.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if err := sess.SetPostgresMode(true); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(`CREATE TABLE mixed ("MixedCol" TEXT)`); err != nil {
		t.Fatal(err)
	}

	c := &client{server: srv, session: sess, ctx: context.Background()}

	// Mixed-case column with FORCE_QUOTE must validate and quote properly.
	cmd, err := parseCopy(`COPY mixed TO STDOUT (FORMAT CSV, FORCE_QUOTE ("MixedCol"))`)
	if err != nil {
		t.Fatalf("parseCopy table: %v", err)
	}
	fields, _, err := c.copyFields(context.Background(), cmd)
	if err != nil {
		t.Fatalf("copyFields mixed-case table: %v", err)
	}
	encoded, err := cmd.encode([]sql.Value{sql.NewTextValue("abc")}, fields)
	if err != nil {
		t.Fatalf("encode csv: %v", err)
	}
	if string(encoded) != "\"abc\"\n" {
		t.Fatalf("encoded = %q, want %q", string(encoded), "\"abc\"\n")
	}

	// COPY (SELECT ...) TO STDOUT must reject unknown FORCE_QUOTE columns.
	badCmd, err := parseCopy(`COPY (SELECT "MixedCol" FROM mixed) TO STDOUT (FORMAT CSV, FORCE_QUOTE (no_such_col))`)
	if err != nil {
		t.Fatalf("parseCopy query: %v", err)
	}
	if _, _, err := c.copyFields(context.Background(), badCmd); err == nil {
		t.Fatalf("expected COPY (SELECT ...) with unknown FORCE_QUOTE column to fail")
	}
}
