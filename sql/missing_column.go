package sql

import "encoding/base64"

// Rows are positional, so only an appended column can be supplied at EOF.
// Constraints that need to examine existing rows keep the rewrite path.
func metadataColumnAddition(stmt *AlterTableStmt) bool {
	col := stmt.Column
	if stmt.Operation != "ADD_COLUMN" || col == nil || stmt.Position != "" ||
		col.PrimaryKey || col.Unique || col.AutoIncrement || col.MySQLAutoIncrement || col.Check != nil || col.RefTable != "" || col.Default == nil {
		return false
	}
	constant := true
	_ = walkExpression(col.Default, func(expr Expression) (bool, error) {
		switch expr.(type) {
		case *LiteralExpr, *UnaryExpr, *BinaryExpr:
			return false, nil
		default:
			constant = false
			return true, nil
		}
	})
	return constant
}

func (s *Schema) addedColumn(info *TableInfo, definition *ColumnDef) ColumnDef {
	col := *definition
	s.stampColumnDefinitions(&col)
	col.MySQL = col.MySQL || s.MySQLMode()
	if col.ColType == ColText && !col.Binary && col.Collation == "" {
		col.Collation = info.DefaultCollation
	}
	if col.Default != nil {
		col.DefaultSQL = formatExpr(col.Default)
	}
	if col.Check != nil {
		col.CheckSQL = formatExpr(col.Check)
	}
	return col
}

func (s *Schema) metadataColumnDefault(info *TableInfo, col ColumnDef) (string, bool) {
	v, err := s.evalDefinitionExpression(col.Default, col.DefaultDialect, nil)
	if err != nil {
		return "", false
	}
	v = assignmentAffinity(v, col)
	row := map[string]Value{col.Name: v}
	target := TableInfo{Name: info.Name, Charset: info.Charset, Columns: []ColumnDef{col}}
	if err := validateRowTypes(&target, row); err != nil || row[col.Name].Null && col.NotNull {
		return "", false
	}
	return base64.StdEncoding.EncodeToString(encodeValue(row[col.Name])), true
}

func missingColumnValue(encoded string) Value {
	if encoded == "" {
		return NewNullValue()
	}
	var local [32]byte
	raw, _ := base64.StdEncoding.AppendDecode(local[:0], []byte(encoded))
	value, _ := decodeValue(raw)
	return value
}
