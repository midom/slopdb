package sql

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"testing"

	"slopdb/storage"
)

// The fixture models an older key algorithm that retained the original case.
// Row payloads and expected answers are independent of the new encoded keys.
func oldCollationFixture(t *testing.T, collision bool) (string, []byte, [][]byte) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	s, tree := statisticsSchema(t, dir)
	if err := s.ExecuteStatement(func() error {
		_, err := s.ExecutePragma(&PragmaStmt{Name: "collation", Value: &LiteralExpr{Value: NewTextValue("NFC_CI")}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	statisticsSQL(t, s, "CREATE TABLE words(id TEXT PRIMARY KEY,tag TEXT UNIQUE)")
	statisticsSQL(t, s, "INSERT INTO words VALUES('A','A')")
	info := s.tables["words"]
	row := map[string]Value{"id": NewTextValue("A"), "tag": NewTextValue("A")}
	newKey := info.encodePK(info.Name, row)
	oldKey := appendClusteredValue([]byte(info.storagePrefix(info.Name)), row["id"])
	mutations := []storage.Mutation{{Key: newKey, Delete: true}, {Key: oldKey, Value: encodeRow(row, info)}}
	keys := [][]byte{oldKey}
	for _, idx := range s.tableIndexes(info.Name) {
		if s.isClusteredIndex(idx) {
			continue
		}
		legacy := *idx
		legacy.collation = BinaryCollation
		legacy.columnCollations = nil
		legacy.binaryColumns = map[string]bool{"id": true, "tag": true}
		mutations = append(mutations, storage.Mutation{Key: encodeRowIndexKey(idx, row, newKey), Delete: true}, storage.Mutation{Key: encodeRowIndexKey(&legacy, row, oldKey), Value: s.encodeIndexValue(idx, row)})
		if collision {
			second := map[string]Value{"id": NewTextValue("a"), "tag": NewTextValue("a")}
			key := appendClusteredValue([]byte(info.storagePrefix(info.Name)), second["id"])
			mutations = append(mutations, storage.Mutation{Key: key, Value: encodeRow(second, info)}, storage.Mutation{Key: encodeRowIndexKey(&legacy, second, key), Value: s.encodeIndexValue(idx, second)})
			keys = append(keys, key)
		}
	}
	version := currentCollationKeyVersion()
	version.Normalization = "previous"
	stamp, err := json.Marshal(version)
	if err != nil {
		t.Fatal(err)
	}
	mutations = append(mutations, storage.Mutation{Key: []byte(collationKeyVersionPrefix), Value: stamp})
	if err := tree.WriteBatch(mutations); err != nil {
		t.Fatal(err)
	}
	if err := tree.Close(); err != nil {
		t.Fatal(err)
	}
	return dir, stamp, keys
}

func TestCollationVersionMigratesClusteredAndSecondaryKeys(t *testing.T) {
	dir, _, _ := oldCollationFixture(t, false)
	for pass := 0; pass < 2; pass++ {
		s, tree := statisticsSchema(t, dir)
		for _, query := range []string{"SELECT id FROM words WHERE id='a'", "SELECT id FROM words WHERE tag='a'"} {
			r := statisticsSQL(t, s, query)
			if len(r.Rows) != 1 || r.Rows[0]["id"].Text != "A" {
				t.Fatal(query, r.Rows)
			}
		}
		var stamp collationKeyVersion
		if _, err := s.loadCatalogJSON(collationKeyVersionPrefix, &stamp); err != nil || stamp != currentCollationKeyVersion() {
			t.Fatal(stamp, err)
		}
		if err := tree.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCollationVersionCollisionIsAtomic(t *testing.T) {
	dir, stamp, keys := oldCollationFixture(t, true)
	tree, err := storage.NewLSMTree(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tree.Close() })
	if _, err := NewSchema(tree, 4096); err == nil {
		t.Fatal("colliding key upgrade accepted")
	}
	got, found, err := tree.Get([]byte(collationKeyVersionPrefix))
	if err != nil || !found || !bytes.Equal(got, stamp) {
		t.Fatal("failed migration published its version", got, err)
	}
	for _, key := range keys {
		if _, found, err := tree.Get(key); err != nil || !found {
			t.Fatal("failed migration removed a legacy row", key, err)
		}
	}
}

func TestReplicaRejectsCollationVersionChanges(t *testing.T) {
	dir, _, _ := oldCollationFixture(t, false)
	opts := storage.DefaultOptions()
	opts.Replica = true
	tree, err := storage.NewLSMTree(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tree.Close() })
	before := tree.Snapshot()
	tree.ReleaseSnapshot(before)
	if _, err := NewSchemaWithOptions(tree, 4096, opts); err == nil {
		t.Fatal("replica attempted an unreplicated collation upgrade")
	}
	after := tree.Snapshot()
	tree.ReleaseSnapshot(after)
	if before != after {
		t.Fatal("replica catalog loading wrote storage", before, after)
	}
}

func TestMalformedCollationVersionRejected(t *testing.T) {
	for _, data := range []string{"null", "{}", "{"} {
		_, tree := statisticsSchema(t, t.TempDir())
		if err := tree.Put([]byte(collationKeyVersionPrefix), []byte(data)); err != nil {
			t.Fatal(err)
		}
		if _, err := NewSchema(tree, 4096); err == nil {
			t.Fatal("malformed version was accepted", data)
		}
	}
}

func TestCollationUpgradeMemoryLimitKeepsLegacyData(t *testing.T) {
	dir, stamp, keys := oldCollationFixture(t, false)
	tree, err := storage.NewLSMTree(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tree.Close() })
	opts := storage.DefaultOptions()
	opts.QueryMemoryBytes = 1
	if _, err := NewSchemaWithOptions(tree, 4096, opts); err == nil {
		t.Fatal("unbounded automatic key migration")
	}
	got, _, err := tree.Get([]byte(collationKeyVersionPrefix))
	if err != nil || !bytes.Equal(got, stamp) {
		t.Fatal("bounded upgrade published a partial version", err)
	}
	for _, key := range keys {
		if _, found, err := tree.Get(key); err != nil || !found {
			t.Fatal("bounded upgrade removed legacy rows", err)
		}
	}
}
