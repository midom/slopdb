package sql

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"
)

func (idx *IndexInfo) columnNames() []string {
	if len(idx.Columns) != 0 {
		return idx.Columns
	}
	return []string{idx.Column}
}

func normalizedIndexColumns(columns []string, column string) []string {
	if len(columns) == 0 && column != "" {
		columns = []string{column}
	}
	result := make([]string, len(columns))
	for i, name := range columns {
		result[i] = strings.ToLower(name)
	}
	return result
}

func validateIndexColumns(columns []ColumnDef, names []string) error {
	if len(names) == 0 {
		return fmt.Errorf("index must have columns")
	}
	available := make(map[string]bool)
	for _, col := range columns {
		available[col.Name] = true
	}
	seen := make(map[string]bool)
	for _, name := range names {
		if !available[name] {
			return fmt.Errorf("no such index column: %s", name)
		}
		if seen[name] {
			return fmt.Errorf("duplicate index column: %s", name)
		}
		seen[name] = true
	}
	return nil
}

// Index ordering assumes every non-NULL component has its declared type.
// Validate after normal column affinity has been applied; NULL remains subject
// to the column's NOT NULL/PRIMARY KEY constraints.
func checkIndexedColumnType(table string, column ColumnDef, value Value) error {
	if !value.Null && value.Type != column.ColType && !(column.ColType == ColInteger && column.Unsigned && value.Type == ColUnsigned) {
		return fmt.Errorf("datatype mismatch for indexed column %s.%s: expected %s, got %s", table, column.Name, column.ColType, value.Type)
	}
	return nil
}

func (s *Schema) validateIndexedRow(table string, row map[string]Value) error {
	for _, column := range s.lookups().indexedColumns[table] {
		if err := checkIndexedColumnType(table, column, row[column.Name]); err != nil {
			return err
		}
	}
	return nil
}

func validateIndexRow(info *TableInfo, columns []string, row map[string]Value) error {
	for _, name := range columns {
		for _, column := range info.Columns {
			if column.Name == name {
				if err := checkIndexedColumnType(info.Name, column, row[name]); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}

func newIndexInfo(name, table string, columns []string, unique bool) *IndexInfo {
	idx := &IndexInfo{Name: name, Table: table, Column: columns[0], IsUnique: unique}
	if len(columns) > 1 {
		idx.Columns = append([]string(nil), columns...)
	}
	return idx
}

func (s *Schema) prepareInlineIndexes(table string, stmt *CreateTableStmt) ([]*IndexInfo, error) {
	reserved := make(map[string]bool)
	for name := range s.indexes {
		reserved[name] = true
	}
	for _, col := range stmt.Columns {
		if (col.PrimaryKey || col.Unique) && len(stmt.PKColumns) <= 1 {
			reserved[table+"_"+col.Name+"_idx"] = true
		}
	}
	var indexes []*IndexInfo
	for _, def := range stmt.Indexes {
		columns := normalizedIndexColumns(def.Columns, "")
		if err := validateIndexColumns(stmt.Columns, columns); err != nil {
			return nil, err
		}
		name := strings.ToLower(def.Name)
		display := def.DisplayName
		if name == "" {
			name = columns[0]
			for n := 2; ; n++ {
				key, _ := s.indexIdentity(table, name, display)
				if !reserved[key] && name != "primary" {
					break
				}
				name = fmt.Sprintf("%s_%d", columns[0], n)
			}
		}
		name, display = s.indexIdentity(table, name, display)
		if reserved[name] {
			return nil, fmt.Errorf("index %q already exists", displayOrName(display, name))
		}
		if displayOrName(display, name) == "primary" {
			return nil, fmt.Errorf("index name PRIMARY is reserved")
		}
		reserved[name] = true
		idx := newIndexInfo(name, table, columns, def.Unique)
		idx.DisplayName = display
		idx.Fulltext = def.Fulltext
		if err := configureFullTextIndex(idx, def.FullTextConfig); err != nil {
			return nil, err
		}
		if idx.Fulltext {
			idx.FulltextVersion = fulltextVersionForIndex(idx)
		}
		if err := validateFulltextIndex(&TableInfo{Columns: stmt.Columns}, idx); err != nil {
			return nil, err
		}
		idx.PrefixLengths = append([]int64(nil), def.PrefixLengths...)
		if idx.hasPrefixes() {
			idx.PrefixEncoding = 1
		}
		if err := validateIndexPrefixes(stmt.Columns, idx); err != nil {
			return nil, err
		}
		idx.setNewKeyEncoding(stmt.Columns)
		indexes = append(indexes, idx)
	}
	return indexes, nil
}

func (s *Schema) isAutoIndex(idx *IndexInfo) bool { return idx.Auto }

func (s *Schema) IsAutoIndex(name string) bool {
	idx := s.indexes[strings.ToLower(name)]
	return idx != nil && s.isAutoIndex(idx)
}

func indexValues(columns []string, row map[string]Value) ([]Value, bool) {
	values := make([]Value, len(columns))
	hasNull := false
	for i, col := range columns {
		value, ok := row[col]
		if !ok {
			value = NewNullValue()
		}
		values[i] = value
		hasNull = hasNull || value.Null
	}
	return values, hasNull
}

func (c Collation) keyValue(value Value) Value {
	if !value.Null && value.Type == ColText {
		value.Text = c.Key(value.Text)
		value.Binary, value.Collation = true, ""
	}
	return value
}

func (idx *IndexInfo) hasPrefixes() bool {
	for _, n := range idx.PrefixLengths {
		if n > 0 {
			return true
		}
	}
	return false
}
func (idx *IndexInfo) prefixLength(column string) int64 {
	for i, name := range idx.columnNames() {
		if name == column && i < len(idx.PrefixLengths) {
			return idx.PrefixLengths[i]
		}
	}
	return 0
}
func (idx *IndexInfo) keyValue(column string, value Value) Value {
	if n := idx.prefixLength(column); n > 0 && !value.Null {
		switch value.Type {
		case ColText:
			if int64(utf8.RuneCountInString(value.Text)) > n {
				count := int64(0)
				for offset := range value.Text {
					if count == n {
						value.Text = value.Text[:offset]
						break
					}
					count++
				}
			}
		case ColBlob:
			if int64(len(value.Blob)) > n {
				value.Blob = value.Blob[:int(n)]
			}
		}
	}
	if idx.binaryColumns[column] {
		return value
	}
	if mode := idx.columnCollations[column]; mode != "" {
		return mode.keyValue(value)
	}
	return idx.collation.keyValue(value)
}

func equalIndexValues(a, b []Value) bool {
	for i := range a {
		if ValueCompare(a[i], b[i]) != 0 {
			return false
		}
	}
	return true
}

const orderedIndexKeyEncoding = 1

// Ordered keys put a NUL after each hex-encoded component. NUL sorts
// before any hex digit, so a value sorts before every extension of itself.
func (idx *IndexInfo) setNewKeyEncoding(columns []ColumnDef) {
	if idx.Fulltext || idx.hasPrefixes() {
		return
	}
	for _, name := range idx.columnNames() {
		for _, col := range columns {
			if col.Name == name && (col.ColType == ColText || col.ColType == ColBlob || col.ColType == ColReal) {
				idx.KeyEncoding = orderedIndexKeyEncoding
				return
			}
		}
	}
}

func (idx *IndexInfo) hexComponents() bool {
	return idx.KeyEncoding == orderedIndexKeyEncoding || len(idx.columnNames()) > 1 || idx.hasPrefixes()
}

func (idx *IndexInfo) componentDelimiter() byte {
	if idx.KeyEncoding == orderedIndexKeyEncoding {
		return 0
	}
	return ':'
}

func (idx *IndexInfo) appendComponent(dst []byte, column string, value Value) []byte {
	encoded := valueToSortableKey(idx.keyValue(column, value))
	if idx.hexComponents() {
		dst = hex.AppendEncode(dst, []byte(encoded))
	} else {
		dst = append(dst, encoded...)
	}
	return append(dst, idx.componentDelimiter())
}

func encodeRowIndexKey(idx *IndexInfo, row map[string]Value, rowKey []byte) []byte {
	key := []byte(idx.storagePrefix())
	for _, column := range idx.columnNames() {
		value, ok := row[column]
		if !ok {
			value = NewNullValue()
		}
		key = idx.appendComponent(key, column, value)
	}
	return append(key, rowKey...)
}

func indexValuePrefix(idx *IndexInfo, value Value) string {
	return string(idx.appendComponent([]byte(idx.storagePrefix()), idx.columnNames()[0], value))
}

func indexTuplePrefix(idx *IndexInfo, values []Value) string {
	prefix := []byte(idx.storagePrefix())
	for i, v := range values {
		prefix = idx.appendComponent(prefix, idx.columnNames()[i], v)
	}
	return string(prefix)
}

// The equality scan has consumed the first component. Skip the remaining
// composite components before reading the complete row key (which may contain ':').
func indexedRowKey(idx *IndexInfo, key []byte, prefixLength int) []byte {
	remaining := key[prefixLength:]
	for i := 1; i < len(idx.columnNames()); i++ {
		n := bytes.IndexByte(remaining, idx.componentDelimiter())
		if n < 0 {
			return nil
		}
		remaining = remaining[n+1:]
	}
	return remaining
}
