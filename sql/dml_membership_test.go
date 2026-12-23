package sql

import (
	"fmt"
	"strings"
	"testing"
)

func TestDMLMembershipUsesBoundedIndex(t *testing.T) {
	s, _ := statisticsSchema(t, t.TempDir())
	statisticsSQL(t, s, "CREATE TABLE parent(id INTEGER PRIMARY KEY, g INTEGER); CREATE INDEX p_group ON parent(g); CREATE TABLE child(id INTEGER PRIMARY KEY, rev INTEGER UNIQUE); INSERT INTO parent VALUES (2,1),(8,1),(10,2)")
	for base := 0; base < 2048; base += 256 {
		var values []string
		for i := base; i < base+256; i++ {
			values = append(values, fmt.Sprintf("(%d,%d)", i+10000, i))
		}
		statisticsSQL(t, s, "INSERT INTO child VALUES "+strings.Join(values, ","))
	}
	profile := s.StartQueryProfile()
	statisticsSQL(t, s, "DELETE FROM child WHERE rev IN (SELECT id FROM parent WHERE g=1)")
	s.StopQueryProfile()
	var childIndexReads int64
	for _, op := range profile.Operators {
		if strings.HasPrefix(op.Relation, "child.") {
			childIndexReads += op.IndexEntriesExamined
		}
	}
	if childIndexReads != 2 || profile.RowsExamined > 12 {
		t.Fatalf("expected two bounded child probes: %+v", profile)
	}
	result := statisticsSQL(t, s, "SELECT rev FROM child WHERE rev IN (2,8,10)")
	if len(result.Rows) != 1 || result.Rows[0]["rev"].Int != 10 {
		t.Fatalf("wrong deleted rows: %v", result.Rows)
	}
}
