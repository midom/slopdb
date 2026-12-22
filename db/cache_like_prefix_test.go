package db

import (
	"reflect"
	"testing"
)

func TestCacheLikeBoundsAndDeleteSemantics(t *testing.T) {
	d := projectionDatabase(t)
	objectExec(t, d, `
		CREATE TABLE objectcache("cache_key" TEXT PRIMARY KEY, exptime TEXT NOT NULL);
		CREATE TABLE removed(k TEXT);
		CREATE TRIGGER capture AFTER DELETE ON objectcache BEGIN INSERT INTO removed VALUES(OLD.cache_key); END;
		INSERT INTO objectcache VALUES
			('parser:render:123:old','20250101000000'),('PARSER:Render:123:new','20270101000000'),
			('parser:render:1234:old','20250101000000'),('parser:hints:123:old','20250101000000'),
			('parser:render:generation',''),('parser:hints:generation',''),
			('parser:render:123:%_é',''),('parser:render:123:%aé',''),
			('parser:render:123:%_É',''),('other:outside','20250101000000'),('parser:elsewhere','20250101000000');
		INSERT INTO objectcache SELECT 'zzz:' || a.cache_key || ':' || b.cache_key,'' FROM objectcache a JOIN objectcache b;
	`)
	const first = "SELECT cache_key FROM objectcache WHERE cache_key LIKE 'parser:render:123:%' ORDER BY cache_key"
	const scan = "SELECT cache_key FROM objectcache WHERE (cache_key || '') LIKE 'parser:render:123:%' ORDER BY cache_key"
	bounded := objectExec(t, d, first)
	if len(bounded.Rows) != 5 || !reflect.DeepEqual(bounded.Rows, objectExec(t, d, scan).Rows) {
		t.Fatalf("bounded LIKE disagrees with scan: %v", bounded.Rows)
	}
	read := objectExec(t, d, "EXPLAIN ANALYZE "+first)
	var rows int64
	for _, op := range read.Profile.Operators {
		if op.Relation == "objectcache" && op.Operator == "RangeScan" {
			rows += op.RowsExamined
		}
	}
	if rows < 5 || rows > 12 {
		t.Fatalf("bounded LIKE examined %d rows", rows)
	}
	escaped := objectExec(t, d, "SELECT cache_key FROM objectcache WHERE cache_key LIKE 'parser:render:123:!%!_é%' ESCAPE '!'")
	if len(escaped.Rows) != 1 || escaped.Rows[0]["cache_key"].Text != "parser:render:123:%_é" {
		t.Fatalf("bad ESCAPE match: %v", escaped.Rows)
	}
	for _, condition := range []string{"cache_key LIKE NULL", "cache_key LIKE 'parser:render:123:!' ESCAPE '!'", "cache_key LIKE ''"} {
		if found := objectExec(t, d, "SELECT cache_key FROM objectcache WHERE "+condition); len(found.Rows) != 0 {
			t.Fatalf("unexpected match for %s: %v", condition, found.Rows)
		}
	}
	unbounded := objectExec(t, d, "SELECT cache_key FROM objectcache WHERE cache_key LIKE '%outside' OR cache_key LIKE 'parser:hints:%' ORDER BY cache_key")
	if len(unbounded.Rows) != 14 || unbounded.Rows[0]["cache_key"].Text != "other:outside" {
		t.Fatalf("unbounded OR arm lost rows: %v", unbounded.Rows)
	}
	s, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	isolationExec(t, s, "BEGIN")
	purge, err := s.Prepare("DELETE FROM objectcache WHERE (cache_key LIKE ? OR cache_key LIKE ?) AND exptime != '' AND exptime <= ?")
	if err != nil {
		t.Fatal(err)
	}
	defer purge.Close()
	args := []any{"parser:render:%", "parser:hints:%", "20261201000000"}
	r, err := purge.Exec(args...)
	if err != nil || r.Changes != 3 || len(isolationExec(t, s, "SELECT k FROM removed").Rows) != 3 {
		t.Fatalf("unexpected purge or trigger result: %v, %v", r, err)
	}
	isolationExec(t, s, "ROLLBACK")
	if len(objectExec(t, d, "SELECT k FROM removed").Rows) != 0 || !reflect.DeepEqual(bounded.Rows, objectExec(t, d, first).Rows) {
		t.Fatal("purge rollback lost rows or retained trigger output")
	}
	if r, err := purge.Exec(args...); err != nil || r.Changes != 3 {
		t.Fatalf("retry purge: %v, %v", r, err)
	}
	exact, err := s.Prepare("DELETE FROM objectcache WHERE cache_key LIKE ?")
	if err != nil {
		t.Fatal(err)
	}
	defer exact.Close()
	if r, err := exact.Exec("parser:render:123:%"); err != nil || r.Changes != 4 {
		t.Fatalf("page-scoped purge: %v, %v", r, err)
	}
	generation := objectExec(t, d, "SELECT cache_key FROM objectcache WHERE cache_key LIKE 'parser:%:generation' ORDER BY cache_key")
	if len(generation.Rows) != 2 || len(objectExec(t, d, "SELECT k FROM removed").Rows) != 7 {
		t.Fatalf("generation keys or trigger effects wrong: %v", generation.Rows)
	}
}

func TestCacheLikeNormalizationUsesMatchingSemantics(t *testing.T) {
	d := projectionDatabase(t)
	objectExec(t, d, `PRAGMA collation='NFC_CI';
		CREATE TABLE cache(k TEXT PRIMARY KEY);
		INSERT INTO cache VALUES('RÉSUMÉ:old'),('other');`)
	got := objectExec(t, d, "SELECT k FROM cache WHERE k LIKE 'résumé:%'")
	if len(got.Rows) != 1 || got.Rows[0]["k"].Text != "RÉSUMÉ:old" {
		t.Fatalf("normalized LIKE returned %v", got.Rows)
	}
	if removed := objectExec(t, d, "DELETE FROM cache WHERE k LIKE 'résumé:%'"); removed.Changes != 1 {
		t.Fatalf("normalized DELETE affected %d rows", removed.Changes)
	}
}
