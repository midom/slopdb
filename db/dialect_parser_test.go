package db

import (
	"testing"

	"slopdb/sql"
)

func TestDialectParserOperatorsAndLiterals(t *testing.T) {
	for _, dialect := range []sql.Dialect{sql.DialectNative, sql.DialectMySQL, sql.DialectPostgreSQL} {
		t.Run(dialect.String(), func(t *testing.T) {
			d, err := Open(t.TempDir(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			s, err := d.NewSession()
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if err := s.SetDialect(dialect); err != nil {
				t.Fatal(err)
			}

			check := func(query string, want ...string) {
				t.Helper()
				result, err := s.Exec(query)
				if err != nil {
					t.Fatal(err)
				}
				if len(result.Rows) != 1 || len(result.Columns) != len(want) {
					t.Fatalf("%s: unexpected result shape: %+v", query, result)
				}
				for i, column := range result.Columns {
					if got := result.Rows[0][column.Name].String(); got != want[i] {
						t.Fatalf("%s: column %d = %q, want %q", query, i, got, want[i])
					}
				}
			}
			reject := func(query string) {
				t.Helper()
				if _, err := s.Exec(query); err == nil {
					t.Fatalf("accepted %q", query)
				}
			}

			if _, err := s.Exec("\ufeffCREATE TABLE t(id INTEGER PRIMARY KEY, café INT); INSERT INTO t VALUES(1, 7)"); err != nil {
				t.Fatal(err)
			}
			check("SELECT café FROM t", "7")
			reject("CREATE TABLE extra(a INT, PRIMARY KEY ())")
			reject("CREATE TABLE extra(a INT, PRIMARY KEY (a, ))")
			reject("CREATE TABLE extra(a TEXT ())")
			reject("SELECT 1 IN (1 2)")
			reject("SELECT 1 NOT IN (1,)")
			reject("SELECT COUNT() FROM t")
			check("SELECT -9223372036854775808", "-9223372036854775808")

			switch dialect {
			case sql.DialectNative:
				check("SELECT 5 | 4 & 1, 1 | 2 << 3, 2 = 3 < 2", "1", "24", "0")
				check("SELECT 1 = 1 = 1, NULL NOT IN (), 0xFFFFFFFFFFFFFFFF", "1", "1", "-1")
				check("SELECT [café] FROM t", "7")
				reject("SELECT 0b101")
			case sql.DialectMySQL:
				check("SELECT 5 | 4 & 1, 1 | 2 << 3, 2 = 3 < 2", "5", "17", "1")
				check("SELECT 1 = 1 = 1, HEX(0xF), 0b101 + 1, HEX(B'100000001')", "1", "0F", "6", "0101")
				check("SELECT 1--2 # trailing comment", "3")
				check("SELECT 1 -- comment\n", "1")
				reject("SELECT [café] FROM t")
				reject("SELECT 1 IN ()")
			case sql.DialectPostgreSQL:
				check("SELECT 5 | 4 & 1, 1 | 2 << 3, 0xFF + 0b1, 0o10", "1", "24", "256", "8")
				check("SELECT E'\\500', (1 = 1) = TRUE, 1 = 1 IS TRUE", "@", "1", "1")
				reject("SELECT 1 = 1 = 1")
				reject("SELECT 1 IN ()")
			}

			aliasQuery := "SELECT 1 AS OfFsEt, 2 AS `QuotedLabel`"
			alias := "OfFsEt"
			if dialect == sql.DialectPostgreSQL {
				aliasQuery = `SELECT 1 AS OfFsEt, 2 AS "QuotedLabel"`
				alias = "offset"
			}
			result, err := s.Exec(aliasQuery)
			if err != nil {
				t.Fatal(err)
			}
			if result.Columns[0].ResultName() != alias || result.Columns[1].ResultName() != "QuotedLabel" {
				t.Fatalf("unexpected alias spelling: %+v", result.Columns)
			}
		})
	}
}

func TestDialectParserPaginationAndQualifiedDrops(t *testing.T) {
	for _, dialect := range []sql.Dialect{sql.DialectNative, sql.DialectMySQL, sql.DialectPostgreSQL} {
		t.Run(dialect.String(), func(t *testing.T) {
			d, err := Open(t.TempDir(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			s, err := d.NewSession()
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if err := s.SetDialect(dialect); err != nil {
				t.Fatal(err)
			}
			for _, query := range []string{"CREATE SCHEMA sample", "CREATE TABLE sample.t(id INTEGER PRIMARY KEY)", "INSERT INTO sample.t VALUES(1),(2)"} {
				if _, err := s.Exec(query); err != nil {
					t.Fatal(err)
				}
			}
			for _, query := range []string{"SELECT id FROM sample.t LIMIT -1", "SELECT id FROM sample.t LIMIT 2 OFFSET -1"} {
				result, err := s.Exec(query)
				if dialect == sql.DialectNative {
					if err != nil || len(result.Rows) != 2 {
						t.Fatalf("%s: %v, %v", query, result, err)
					}
				} else if err == nil {
					t.Fatalf("accepted %s", query)
				}
			}
			stmt, err := s.Prepare("SELECT id FROM sample.t ORDER BY id LIMIT ? OFFSET ?")
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			if _, err := stmt.Exec(-1, -1); (err == nil) != (dialect == sql.DialectNative) {
				t.Fatalf("bound negative LIMIT/OFFSET: %v", err)
			}
			result, err := stmt.Exec(1, 1)
			if err != nil || len(result.Rows) != 1 || result.Rows[0]["id"].Int != 2 {
				t.Fatalf("positive bound LIMIT/OFFSET: %v, %v", result, err)
			}
			if _, err := s.Exec("DROP TABLE sample.t"); err != nil {
				t.Fatal(err)
			}
		})
	}
}
