package db

import (
	"bytes"
	"reflect"
	"testing"

	"slopdb/storage"
)

func TestConstantColumnDefaultUsesCatalogOnly(t *testing.T) {
	dir := t.TempDir()
	opts := storage.DefaultOptions()
	opts.DisableWALSync = true
	open := func() *Database {
		t.Helper()
		d, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = d.Close() })
		return d
	}
	d := open()
	objectExec(t, d, "CREATE TABLE entries(id INTEGER PRIMARY KEY, amount INTEGER); CREATE INDEX amount_idx ON entries(amount); INSERT INTO entries VALUES(1,20),(2,30)")
	readPhysical := func() []storage.KeyValue {
		t.Helper()
		var out []storage.KeyValue
		rows := d.lsm.NewIteratorRange([]byte{1}, []byte{3}, false)
		defer rows.Close()
		for rows.Valid() {
			key := rows.Key()
			key.UserKey = bytes.Clone(key.UserKey)
			out = append(out, storage.KeyValue{Key: key, Value: bytes.Clone(rows.Value())})
			rows.Next()
		}
		if err := storage.IteratorError(rows); err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := readPhysical()
	if len(before) != 4 {
		t.Fatalf("physical row and index entries = %d", len(before))
	}
	const add = "ALTER TABLE entries ADD COLUMN added INTEGER NOT NULL DEFAULT (2 + 5)"
	explain := objectExec(t, d, "EXPLAIN "+add)
	step := explain.Rows[0]
	if step["work"].Text != "catalog-only" || step["scan_rows"].Int != 0 || step["rewrite_rows"].Int != 0 || step["rebuild_indexes"].Int != 0 {
		t.Fatal(explain.Rows)
	}
	objectExec(t, d, add+"; ALTER TABLE entries ADD COLUMN payload BLOB DEFAULT X'00FF'; ALTER TABLE entries ADD COLUMN label TEXT DEFAULT 'legacy'")
	if after := readPhysical(); !reflect.DeepEqual(after, before) {
		t.Fatal("column additions changed existing row or index bytes or sequence numbers")
	}
	objectExec(t, d, "ALTER TABLE entries ALTER COLUMN added SET DEFAULT 11; ALTER TABLE entries ALTER COLUMN payload DROP DEFAULT; INSERT INTO entries(id,amount,label) VALUES(3,40,NULL)")
	assertProjection(t, objectExec(t, d, "SELECT id,added FROM entries ORDER BY id"), []string{"id", "added"}, [][]int64{{1, 7}, {2, 7}, {3, 11}})
	assertProjection(t, objectExec(t, d, "SELECT SUM(added) AS total FROM entries"), []string{"total"}, [][]int64{{25}})
	assertProjection(t, objectExec(t, d, "SELECT COUNT(*) AS n FROM entries WHERE label LIKE 'leg%'"), []string{"n"}, [][]int64{{2}})
	assertProjection(t, objectExec(t, d, "SELECT id FROM entries WHERE amount>=20 AND added=7 ORDER BY amount"), []string{"id"}, [][]int64{{1}, {2}})

	point, err := d.Prepare("SELECT added,payload,label FROM entries WHERE id=?")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{1, 2, 3} {
		r, err := point.Exec(id)
		if err != nil || len(r.Rows) != 1 {
			t.Fatal(r, err)
		}
		v := r.Rows[0]
		if id <= 2 {
			if v["added"].Int != 7 || !bytes.Equal(v["payload"].Blob, []byte{0, 255}) || v["label"].Text != "legacy" {
				t.Fatal(v)
			}
			v["payload"].Blob[0] = 17
		} else if v["added"].Int != 11 || !v["payload"].Null || !v["label"].Null {
			t.Fatal(v)
		}
	}
	point.Close()
	rows, err := d.Query("SELECT id,added FROM entries ORDER BY id LIMIT 2")
	if err != nil {
		t.Fatal(err)
	}
	for id := int64(1); id <= 2; id++ {
		if !rows.Next() {
			t.Fatal("missing streaming row", rows.Err())
		}
		result, err := rows.Values()
		if err != nil || len(result) != 2 || result[0].Int != id || result[1].Int != 7 {
			t.Fatal(result, err)
		}
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	objectExec(t, d, "CREATE INDEX added_idx ON entries(added); UPDATE entries SET amount=amount+1 WHERE id=1")
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = open()
	assertProjection(t, objectExec(t, d, "SELECT id,added FROM entries WHERE added=7 ORDER BY id"), []string{"id", "added"}, [][]int64{{1, 7}, {2, 7}})
	if _, err := d.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
	objectExec(t, d, "ALTER TABLE entries RENAME COLUMN label TO description; ALTER TABLE entries DROP COLUMN payload")
	assertProjection(t, objectExec(t, d, "SELECT id,added,amount FROM entries ORDER BY id"), []string{"id", "added", "amount"}, [][]int64{{1, 7, 21}, {2, 7, 30}, {3, 11, 40}})
	if _, err := d.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
}

func TestConstantColumnDefaultAtomicityAndRewriteFallback(t *testing.T) {
	d := projectionDatabase(t)
	objectExec(t, d, "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1),(2)")
	if _, err := d.Exec("ALTER TABLE t ADD COLUMN valid INTEGER DEFAULT 0, ADD COLUMN invalid INTEGER NOT NULL DEFAULT NULL"); err == nil {
		t.Fatal("invalid default accepted")
	}
	if _, err := d.Exec("SELECT valid FROM t"); err == nil {
		t.Fatal("failed multi-action ALTER published its first column")
	}
	explain := objectExec(t, d, "EXPLAIN ALTER TABLE t ADD COLUMN v INTEGER DEFAULT 5 FIRST")
	if explain.Rows[0]["rewrite_rows"].Int != 1 {
		t.Fatal(explain.Rows)
	}
	objectExec(t, d, "ALTER TABLE t ADD COLUMN v INTEGER DEFAULT 5 FIRST")
	assertProjection(t, objectExec(t, d, "SELECT * FROM t ORDER BY id"), []string{"v", "id"}, [][]int64{{5, 1}, {5, 2}})
	if _, err := d.Exec("ALTER TABLE t ADD COLUMN u INTEGER UNIQUE DEFAULT 5"); err == nil {
		t.Fatal("unique constant accepted for multiple rows")
	}
}
