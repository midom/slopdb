package sql

import (
	"strings"
	"testing"
)

func wideForeignRow() (*Schema, *TableInfo, []byte) {
	info := &TableInfo{Name: "t", PKColumns: []string{"id"}, Columns: []ColumnDef{
		{Name: "id", ColType: ColInteger},
		{Name: "payload", ColType: ColText},
		{Name: "parent", ColType: ColInteger},
	}, ForeignKeys: []ForeignKeyDef{{Columns: []string{"parent"}, RefTable: "t"}}}
	data := encodeRow(map[string]Value{"id": NewIntValue(4), "parent": NewIntValue(1),
		"payload": NewTextValue(strings.Repeat("w", 96<<10))}, info)
	return &Schema{tables: map[string]*TableInfo{"t": info}}, info, data
}

func TestForeignProjectionSkipsUnreferencedLargeFields(t *testing.T) {
	s, _, data := wideForeignRow()
	row := s.decodeForeignRow("t", data)
	if len(row) != 2 || row["id"].Int != 4 || row["parent"].Int != 1 {
		t.Fatal(row)
	}
}

func BenchmarkForeignKeyRowDecode(b *testing.B) {
	s, info, data := wideForeignRow()
	b.Run("all", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if decodeRow(data, info)["parent"].Int != 1 {
				b.Fatal("wrong value")
			}
		}
	})
	b.Run("projected", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if s.decodeForeignRow("t", data)["parent"].Int != 1 {
				b.Fatal("wrong value")
			}
		}
	})
}
