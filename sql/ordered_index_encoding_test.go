package sql

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"slopdb/storage"
)

func TestOrderedIndexEncodingAndLegacyReopen(t *testing.T) {
	for _, layout := range []struct {
		name   string
		legacy bool
	}{{name: "ordered"}, {name: "legacy", legacy: true}} {
		t.Run(layout.name, func(t *testing.T) {
			dir := t.TempDir()
			s, tree := statisticsSchema(t, dir)
			statisticsSQL(t, s, `
				CREATE TABLE entries(id INTEGER PRIMARY KEY, label TEXT, data BLOB, score REAL);
				CREATE INDEX by_label ON entries(label);
				CREATE INDEX by_data ON entries(data);
				CREATE INDEX by_score ON entries(score);
			`)
			var mutations []storage.Mutation
			for i, label := range []string{"a!", "a", "a\x00", "a:", "a\xff"} {
				row := map[string]Value{
					"id": NewIntValue(int64(i + 1)), "label": NewTextValue(label), "data": NewBlobValue([]byte(label)),
					"score": NewRealValue([]float64{0.5, math.Copysign(0, -1), -3, 0.25, -1}[i]),
				}
				info := s.tables["entries"]
				key := info.encodePK(info.Name, row)
				mutations = append(mutations, storage.Mutation{Key: key, Value: encodeRow(row, info)})
				for _, idx := range s.tableIndexes(info.Name) {
					if s.isClusteredIndex(idx) {
						continue
					}
					diskIndex := *idx
					if layout.legacy {
						diskIndex.KeyEncoding = 0
					}
					indexKey := encodeRowIndexKey(&diskIndex, row, key)
					if layout.legacy && idx.Name == "by_score" && i == 1 {
						// Before canonicalization, the REAL sign transform
						// encoded negative zero as eight zero bytes.
						clear(indexKey[len(idx.storagePrefix())+1 : len(idx.storagePrefix())+9])
					}
					mutations = append(mutations, storage.Mutation{Key: indexKey, Value: s.encodeIndexValue(idx, row)})
				}
			}
			if layout.legacy {
				for _, idx := range s.indexes {
					idx.KeyEncoding = 0
				}
				catalog, err := json.Marshal(s.indexes)
				if err != nil {
					t.Fatal(err)
				}
				mutations = append(mutations, storage.Mutation{Key: []byte(schemaIdxPrefix), Value: catalog})
			}
			if err := tree.WriteBatch(mutations); err != nil {
				t.Fatal(err)
			}
			if err := tree.Close(); err != nil {
				t.Fatal(err)
			}
			s, _ = statisticsSchema(t, dir)

			check := func(query string, want []int64, ordered bool) {
				t.Helper()
				result := statisticsSQL(t, s, query)
				var ids []int64
				for _, row := range result.Rows {
					ids = append(ids, row["id"].Int)
				}
				if !reflect.DeepEqual(ids, want) {
					t.Fatalf("%s: ids %v, want %v", query, ids, want)
				}
				plan := statisticsSQL(t, s, "EXPLAIN "+query)
				var sorted bool
				for _, row := range plan.Rows {
					sorted = sorted || row["opcode"].Text == "SorterOpen"
				}
				if sorted == ordered {
					t.Fatalf("%s: explicit sort = %v", query, sorted)
				}
			}
			check("SELECT id FROM entries ORDER BY label LIMIT 5", []int64{2, 3, 1, 4, 5}, !layout.legacy)
			check("SELECT id FROM entries ORDER BY data DESC LIMIT 5", []int64{5, 4, 1, 3, 2}, !layout.legacy)
			check("SELECT id FROM entries WHERE score>=0.2 ORDER BY score LIMIT 5", []int64{4, 1}, true)
			check("SELECT id FROM entries WHERE score<-0.1 ORDER BY score LIMIT 5", []int64{3, 5}, true)
			check("SELECT id FROM entries ORDER BY score LIMIT 5", []int64{3, 5, 2, 4, 1}, !layout.legacy)
			check("SELECT id FROM entries WHERE label LIKE 'a!%' ORDER BY label LIMIT 5", []int64{1}, !layout.legacy)
			if !layout.legacy {
				// Signed zeros share the same ordered secondary key prefix.
				idx := s.indexes["by_score"]
				if !bytes.Equal(
					idx.appendComponent(nil, "score", NewRealValue(0)),
					idx.appendComponent(nil, "score", NewRealValue(math.Copysign(0, -1))),
				) {
					t.Fatal("distinct index prefixes for signed zero")
				}
			}
		})
	}
}
