package sql

import (
	"fmt"
	"strings"
	"testing"
)

func TestRenderLookupCursorWork(t *testing.T) {
	for _, size := range []int{1000, 10000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			s, lsm := statisticsSchema(t, t.TempDir())
			statisticsSQL(t, s, "CREATE TABLE content(id INTEGER PRIMARY KEY,rev INTEGER UNIQUE,text_id INTEGER,html TEXT)")
			for start := 1; start <= size; start += 256 {
				rows := make([]string, 0, 256)
				for i := start; i <= size && i < start+256; i++ {
					rows = append(rows, fmt.Sprintf("(%d,%d,%d,'html %d')", i, 2*i, 3*i, i))
				}
				statisticsSQL(t, s, "INSERT INTO content VALUES"+strings.Join(rows, ","))
			}
			check := func(query, path string, want, rows, entries, seeks, advances int64, drain bool) {
				t.Helper()
				p := s.StartQueryProfile()
				defer s.StopQueryProfile()
				if err := s.StartStatement(); err != nil {
					t.Fatal(err)
				}
				defer s.EndStatement()
				c, handled, err := s.OpenRowCursor(statisticsSelect(t, query))
				if err != nil || !handled {
					t.Fatalf("cursor unavailable: %v", err)
				}
				defer c.Close()
				if p.RowsExamined != 0 || p.IndexEntriesExamined != 0 || p.PointLookups != 0 {
					t.Fatal("opening a cursor read physical rows")
				}
				row, found, err := c.Next()
				if err != nil || found != (want != 0) || found && row["text_id"].Int != want {
					t.Fatalf("unexpected row for %s: %v, %v", query, row, err)
				}
				if drain && found {
					if _, ok, err := c.Next(); ok || err != nil {
						t.Fatalf("expected EOF: %v, %v", ok, err)
					}
				}
				c.Close()
				if p.RowsExamined != rows || p.IndexEntriesExamined != entries {
					t.Fatalf("%s examined rows=%d index entries=%d", query, p.RowsExamined, p.IndexEntriesExamined)
				}
				for _, op := range p.Operators {
					if op.Operator == path && op.IteratorSeeks == seeks && op.IteratorAdvances == advances &&
						(op.BytesDecoded > 0) == found {
						return
					}
				}
				t.Fatalf("missing cursor trace for %s: %+v", query, p.Operators)
			}
			check("SELECT text_id FROM content WHERE rev=13", "CursorIndex", 0, 0, 0, 1, 0, true)
			last := fmt.Sprintf("SELECT text_id FROM content WHERE rev=%d", 2*size)
			check(last, "CursorIndex", int64(3*size), 1, 1, 1, 0, false)
			check(last, "CursorIndex", int64(3*size), 1, 1, 1, 1, true)
			check("SELECT text_id FROM content WHERE id=12000", "CursorPoint", 0, 0, 0, 0, 0, true)
			statisticsSQL(t, s, "CREATE INDEX rev_text ON content(rev,text_id); ANALYZE")
			check(last, "CursorCovering", int64(3*size), 0, 1, 1, 0, false)
			check("SELECT text_id FROM content WHERE rev=13", "CursorCovering", 0, 0, 0, 1, 0, true)
			check(last+" AND html<>''", "CursorIndex", int64(3*size), 1, 1, 1, 0, false)

			ordinary := statisticsSQL(t, s, "EXPLAIN ANALYZE "+last)
			if ordinary.Profile == nil || ordinary.Profile.RowsExamined != 0 || ordinary.Profile.IndexEntriesExamined != 1 {
				t.Fatalf("ordinary SELECT did not use the covering index: %+v", ordinary.Profile)
			}
			info, idx := s.tables["content"], s.indexes["rev_text"]
			row := map[string]Value{"id": NewIntValue(int64(size)), "rev": NewIntValue(int64(2 * size)), "text_id": NewIntValue(int64(3 * size))}
			legacyKey := encodeRowIndexKey(idx, row, info.encodePK(info.Name, row))
			if err := lsm.Put(legacyKey, nil); err != nil {
				t.Fatal(err)
			}
			check(last, "CursorCovering", int64(3*size), 1, 1, 1, 0, false)
			legacy := statisticsSQL(t, s, last)
			if len(legacy.Rows) != 1 || legacy.Rows[0]["text_id"].Int != int64(3*size) {
				t.Fatalf("missing covering payload lost row: %v", legacy.Rows)
			}
		})
	}
}

func TestCacheLikeDeleteUsesClusteredBounds(t *testing.T) {
	s, _ := statisticsSchema(t, t.TempDir())
	statisticsSQL(t, s, "CREATE TABLE objectcache(k TEXT PRIMARY KEY,expires TEXT)")
	values := make([]string, 0, 260)
	for i := range 256 {
		values = append(values, fmt.Sprintf("('outside:%d','1')", i))
	}
	values = append(values, "('PARSER:render:123:a','1')", "('parser:render:1234:a','1')",
		"('parser:hints:123','1')", "('parser:purge:123','')")
	statisticsSQL(t, s, "INSERT INTO objectcache VALUES "+strings.Join(values, ","))
	profile := s.StartQueryProfile()
	statisticsSQL(t, s, "DELETE FROM objectcache WHERE (k LIKE 'parser:render:123:%' OR k LIKE 'parser:hints:%') AND expires!='' AND expires<='1'")
	s.StopQueryProfile()
	var rows int64
	for _, op := range profile.Operators {
		if op.Relation == "objectcache" && op.Operator == "RangeScan" {
			rows += op.RowsExamined
		}
	}
	if rows != 4 {
		t.Fatalf("DELETE examined %d rows, want four bounded candidates", rows)
	}
	r := statisticsSQL(t, s, "SELECT k FROM objectcache WHERE k LIKE 'parser:%' ORDER BY k")
	if len(r.Rows) != 2 || r.Rows[0]["k"].Text != "parser:purge:123" || r.Rows[1]["k"].Text != "parser:render:1234:a" {
		t.Fatalf("remaining cache rows: %v", r.Rows)
	}
}
