package sql

import (
	"math"
	"strings"
	"testing"

	"slopdb/storage"
)

func openReviewSQLSchema(t *testing.T) *Schema {
	t.Helper()
	opt := storage.DefaultOptions()
	opt.DisableWALSync = true
	lsm, err := storage.NewLSMTree(t.TempDir(), opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lsm.Close() })
	s, err := NewSchema(lsm, 4096)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func execReviewSQL(t *testing.T, s *Schema, query string) *ResultSet {
	t.Helper()
	stmts, err := Parse(query)
	if err != nil {
		t.Fatalf("parse %q: %v", query, err)
	}
	var last *ResultSet
	for _, stmt := range stmts {
		switch x := stmt.(type) {
		case *CreateTableStmt:
			if err := s.CreateTable(x); err != nil {
				t.Fatalf("exec %q: %v", query, err)
			}
		case *InsertStmt:
			if err := s.ExecuteStatement(func() error { _, _, err := s.Insert(x); return err }); err != nil {
				t.Fatalf("exec %q: %v", query, err)
			}
		case *SelectStmt:
			rs, err := s.Select(x)
			if err != nil {
				t.Fatalf("exec %q: %v", query, err)
			}
			last = rs
		case *DeleteStmt:
			if err := s.ExecuteStatement(func() error { _, _, err := s.Delete(x); return err }); err != nil {
				t.Fatalf("exec %q: %v", query, err)
			}
		case *AlterTableStmt:
			if err := s.AlterTable(x); err != nil {
				t.Fatalf("exec %q: %v", query, err)
			}
		case *NamespaceStmt:
			if _, err := s.ExecuteNamespace(x); err != nil {
				t.Fatalf("exec %q: %v", query, err)
			}
		default:
			t.Fatalf("unsupported stmt %T in %q", stmt, query)
		}
	}
	return last
}

func TestAccessRangeBoundsUnsignedDecimalJSON(t *testing.T) {
	s := openReviewSQLSchema(t)
	s.SetDialect(DialectMySQL)
	execReviewSQL(t, s, `CREATE TABLE u (id BIGINT UNSIGNED PRIMARY KEY);`)
	execReviewSQL(t, s, `INSERT INTO u VALUES (1), (10000000000000000000);`)
	rs := execReviewSQL(t, s, `SELECT id FROM u WHERE id > 0 ORDER BY id;`)
	if len(rs.Rows) != 2 {
		t.Fatalf("BIGINT UNSIGNED range scan returned %d rows, want 2: %+v", len(rs.Rows), rs.Rows)
	}

	execReviewSQL(t, s, `CREATE TABLE d (v DECIMAL(10,2) PRIMARY KEY);`)
	execReviewSQL(t, s, `INSERT INTO d VALUES (1.50), (2.50);`)
	rs = execReviewSQL(t, s, `SELECT v FROM d WHERE v > 1.00 ORDER BY v;`)
	if len(rs.Rows) != 2 {
		t.Fatalf("DECIMAL range scan returned %d rows, want 2: %+v", len(rs.Rows), rs.Rows)
	}
}

func TestHashJoinAndInSubqueryMixedNumericAndJSON(t *testing.T) {
	s := openReviewSQLSchema(t)
	execReviewSQL(t, s, `CREATE TABLE a (k INT); CREATE TABLE b (k DECIMAL(10,2));`)
	execReviewSQL(t, s, `INSERT INTO a VALUES (10), (20); INSERT INTO b VALUES (10.00);`)

	rs := execReviewSQL(t, s, `SELECT a.k FROM a JOIN b ON a.k = b.k;`)
	if len(rs.Rows) != 1 || rs.Rows[0][rs.Columns[0].Name].Int != 10 {
		t.Fatalf("hash join INT=DECIMAL failed: %+v", rs.Rows)
	}
	rs = execReviewSQL(t, s, `SELECT 10 NOT IN (SELECT k FROM b) AS r;`)
	if len(rs.Rows) != 1 || rs.Rows[0]["r"].Int != 0 {
		t.Fatalf("10 NOT IN (DECIMAL 10.00) = %+v, want 0", rs.Rows)
	}
	// Exact binary float 1.5 == DECIMAL 1.50
	if string(appendValueIdentity(nil, NewRealValue(1.5))) != string(appendValueIdentity(nil, Value{Type: ColDecimal, Text: "1.50"})) {
		t.Fatal("appendValueIdentity mismatch between REAL 1.5 and DECIMAL 1.50")
	}
	// JSON key-order canonicalization
	j1, _ := NewJSONValue(`{"a":1,"b":2}`)
	j2, _ := NewJSONValue(`{"b":2,"a":1}`)
	if string(appendEqualityKey(nil, j1)) != string(appendEqualityKey(nil, j2)) {
		t.Fatal("appendEqualityKey mismatch for equivalent JSON objects")
	}
}

func TestAlterTableCollationPKValidation(t *testing.T) {
	s := openReviewSQLSchema(t)
	s.SetDialect(DialectMySQL)
	execReviewSQL(t, s, `CREATE TABLE t (k VARCHAR(20) COLLATE UTF8MB4_GENERAL_CI PRIMARY KEY, v INT);`)
	execReviewSQL(t, s, `INSERT INTO t VALUES ('ab', 1), ('A', 2);`)
	stmts, err := Parse(`ALTER TABLE t MODIFY COLUMN k VARCHAR(1) COLLATE UTF8MB4_GENERAL_CI;`)
	if err != nil {
		t.Fatal(err)
	}
	// Truncating 'ab' -> 'a' collides with 'A' under UTF8MB4_GENERAL_CI and must fail
	// (or fail truncation/uniqueness) without silently overwriting a row.
	if err := s.AlterTable(stmts[0].(*AlterTableStmt)); err == nil {
		rs := execReviewSQL(t, s, `SELECT COUNT(*) AS c FROM t;`)
		if rs.Rows[0]["c"].Int != 2 {
			t.Fatalf("ALTER TABLE silently overwrote row: count=%d", rs.Rows[0]["c"].Int)
		}
	}
}

func TestNaNAndInfDoNotPanic(t *testing.T) {
	nan := NewRealValue(math.NaN())
	posInf := NewRealValue(math.Inf(1))
	negInf := NewRealValue(math.Inf(-1))
	dec, _ := NewDecimalValue("1.50")
	zero := NewIntValue(0)

	if ValueCompare(zero, nan) == 0 {
		t.Fatal("ValueCompare(0, NaN) returned 0")
	}
	_ = exactNumericCompare(nan, dec)
	_ = exactNumericCompare(posInf, dec)
	_ = exactNumericCompare(negInf, dec)
	_ = exactNumericCompare(dec, nan)

	// Aggregate SUM with mixed DECIMAL and NaN must not panic.
	var st aggregateState
	f := &FuncCallExpr{Name: "SUM"}
	if err := addAggregateValue(&st, f, dec); err != nil {
		t.Fatal(err)
	}
	if err := addAggregateValue(&st, f, nan); err != nil {
		t.Fatal(err)
	}
}

func TestParserDepthLimitAndIntervalExponentCap(t *testing.T) {
	deep := "SELECT " + strings.Repeat("(", 300) + "1" + strings.Repeat(")", 300)
	if _, err := Parse(deep); err == nil {
		t.Fatal("expected nesting depth error for 300 nested parens")
	}
	deepNot := "SELECT " + strings.Repeat("NOT ", 300) + "1"
	if _, err := Parse(deepNot); err == nil {
		t.Fatal("expected nesting depth error for 300 nested NOTs")
	}
	if _, _, _, err := ParsePostgresInterval("1e999999999 seconds"); err == nil {
		t.Fatal("expected error for huge interval exponent")
	}
}

func TestTriggerRenamePreservesMultiRowInsert(t *testing.T) {
	stmts, err := Parse(`INSERT IGNORE INTO log VALUES ('a'), ('b');`)
	if err != nil {
		t.Fatal(err)
	}
	rendered, err := formatDMLStatement(stmts[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rendered, "INSERT IGNORE INTO") {
		t.Fatalf("lost IGNORE in trigger rewrite: %s", rendered)
	}
	if !strings.Contains(rendered, "'a'") || !strings.Contains(rendered, "'b'") {
		t.Fatalf("lost row 0 in multi-row INSERT rewrite: %s", rendered)
	}
}

func TestOpenRowCursorEnumPKOrder(t *testing.T) {
	s := openReviewSQLSchema(t)
	s.SetDialect(DialectMySQL)
	execReviewSQL(t, s, `CREATE TABLE e (s ENUM('z', 'a') PRIMARY KEY);`)
	execReviewSQL(t, s, `INSERT INTO e VALUES ('z'), ('a');`)
	stmts, err := Parse(`SELECT s FROM e ORDER BY s ASC;`)
	if err != nil {
		t.Fatal(err)
	}
	if cursor, handled, err := s.OpenRowCursor(stmts[0].(*SelectStmt)); err != nil {
		t.Fatal(err)
	} else if handled {
		cursor.Close()
		t.Fatal("OpenRowCursor must not stream ENUM PK ORDER BY in alphabetical key order")
	}
	rs := execReviewSQL(t, s, `SELECT s FROM e ORDER BY s ASC;`)
	if len(rs.Rows) != 2 || rs.Rows[0]["s"].Text != "z" || rs.Rows[1]["s"].Text != "a" {
		t.Fatalf("wrong ENUM ORDER BY result: %+v", rs.Rows)
	}
}

func TestMultipleUnnamedFKsAndDropSchemaCascade(t *testing.T) {
	s := openReviewSQLSchema(t)
	execReviewSQL(t, s, `
		CREATE TABLE p (id INT PRIMARY KEY);
		CREATE TABLE c (
			id INT PRIMARY KEY,
			a_id INT REFERENCES p(id) ON DELETE SET NULL,
			b_id INT REFERENCES p(id) ON DELETE SET NULL
		);
		INSERT INTO p VALUES (1);
		INSERT INTO c VALUES (10, 1, 1);
	`)
	execReviewSQL(t, s, `DELETE FROM p WHERE id = 1;`)
	rs := execReviewSQL(t, s, `SELECT a_id, b_id FROM c WHERE id = 10;`)
	if !rs.Rows[0]["a_id"].Null || !rs.Rows[0]["b_id"].Null {
		t.Fatalf("expected both unnamed FK columns to be SET NULL, got %+v", rs.Rows[0])
	}

	// Intra-schema FKs in alphabetical reverse order (s1.a parent, s1.b child)
	execReviewSQL(t, s, `CREATE SCHEMA s1;`)
	execReviewSQL(t, s, `CREATE TABLE s1.a (id INT PRIMARY KEY);`)
	execReviewSQL(t, s, `CREATE TABLE s1.b (id INT PRIMARY KEY, a_id INT REFERENCES s1.a(id));`)
	execReviewSQL(t, s, `DROP SCHEMA s1 CASCADE;`)
}

func TestPostgresLikeCaseSensitiveAndEscape(t *testing.T) {
	s := openReviewSQLSchema(t)
	s.SetDialect(DialectPostgreSQL)
	rs := execReviewSQL(t, s, `SELECT ('abc' LIKE 'ABC') AS cs, ('abc' ILIKE 'ABC') AS ci;`)
	if rs.Rows[0]["cs"].Int != 0 || rs.Rows[0]["ci"].Int != 1 {
		t.Fatalf("Postgres LIKE/ILIKE mismatch: %+v", rs.Rows[0])
	}
	rs = execReviewSQL(t, s, `SELECT ('a%b' ILIKE 'A!%B' ESCAPE '!') AS esc, ('a%b' ILIKE 'AE%B' ESCAPE 'E') AS esc2;`)
	if rs.Rows[0]["esc"].Int != 1 || rs.Rows[0]["esc2"].Int != 1 {
		t.Fatalf("ILIKE ESCAPE mismatch: %+v", rs.Rows[0])
	}
}

func TestJSONOverlapsNestedNumbersAndSymmetry(t *testing.T) {
	s := openReviewSQLSchema(t)
	s.SetDialect(DialectMySQL)
	rs := execReviewSQL(t, s, `SELECT JSON_OVERLAPS('[{"a": 1.0}]', '[{"a": 1}]') AS n, JSON_OVERLAPS('{"a": 1}', '[{"a": 1}]') AS s1, JSON_OVERLAPS('[{"a": 1}]', '{"a": 1}') AS s2;`)
	if rs.Rows[0]["n"].Int != 1 || rs.Rows[0]["s1"].Int != 1 || rs.Rows[0]["s2"].Int != 1 {
		t.Fatalf("JSON_OVERLAPS mismatch: %+v", rs.Rows[0])
	}
}
