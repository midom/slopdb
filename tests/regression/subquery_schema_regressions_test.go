package regression

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"slopdb/db"
	"slopdb/sql"
)

func TestCorrelatedNamedWindowDependencies(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE outer_t(id INTEGER PRIMARY KEY); INSERT INTO outer_t VALUES(1),(2)")
	exec("CREATE TABLE inner_t(v INTEGER PRIMARY KEY); INSERT INTO inner_t VALUES(10),(20)")
	for _, dialect := range []sql.Dialect{sql.DialectNative, sql.DialectMySQL, sql.DialectPostgreSQL} {
		if err := s.SetDialect(dialect); err != nil {
			t.Fatal(err)
		}
		for _, window := range []string{
			"w AS (ORDER BY CASE WHEN o.id=1 THEN v ELSE -v END)",
			"parent AS (ORDER BY CASE WHEN o.id=1 THEN v ELSE -v END),w AS (parent)",
		} {
			query := "SELECT o.id,(SELECT FIRST_VALUE(v) OVER w FROM inner_t WINDOW " + window + " LIMIT 1) AS picked FROM outer_t o ORDER BY o.id"
			t.Run(fmt.Sprintf("%s/%s", dialect, window), func(t *testing.T) {
				checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{1, 10}, {2, 20}})
				query = "SELECT (SELECT FIRST_VALUE(v) OVER w FROM inner_t WINDOW " + window + " LIMIT 1) AS picked FROM outer_t o ORDER BY o.id"
				checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{10}, {20}})
			})
		}
	}
	if err := s.SetDialect(sql.DialectMySQL); err != nil {
		t.Fatal(err)
	}
	exec("SET @n=0")
	exec("SELECT (SELECT SUM(v) OVER w FROM inner_t WINDOW w AS (ORDER BY (@n:=@n+1)) LIMIT 1) AS v FROM outer_t")
	assertNumericGroupingRows(t, exec("SELECT @n AS n"), [][]int64{{4}})
}

func TestSubqueryMemoPreservesValueAnnotations(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE source(id INTEGER PRIMARY KEY); INSERT INTO source VALUES(1),(2)")
	exec("PRAGMA collation='NFC_CI'")
	for _, value := range []string{
		"CASE WHEN id=1 THEN BINARY 'a' ELSE 'a' END",
		"CASE WHEN id=1 THEN 'a' COLLATE utf8_bin ELSE 'a' COLLATE utf8_general_ci END",
	} {
		query := "SELECT o.id,o.x='A' AS direct,(SELECT o.x='A') AS nested FROM (SELECT id," + value + " AS x FROM source) o ORDER BY o.id"
		t.Run(value, func(t *testing.T) {
			checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{1, 0, 0}, {2, 1, 1}})
		})
	}
	query := "SELECT o.id,CAST(o.x AS DECIMAL(30,0)) AS direct,(SELECT CAST(o.x AS DECIMAL(30,0))) AS nested FROM (SELECT id,CASE WHEN id=1 THEN 9007199254740992.0 ELSE 9007199254740993.0 END AS x FROM source) o ORDER BY o.id"
	check := func() {
		t.Helper()
		result := exec(query)
		if len(result.Rows) != 2 {
			t.Fatal(result.Rows)
		}
		for i, want := range []string{"9007199254740992", "9007199254740993"} {
			if result.Rows[i]["direct"].Text != want || result.Rows[i]["nested"].Text != want {
				t.Fatalf("row %d lost literal provenance: %v", i, result.Rows[i])
			}
		}
	}
	check()
	s.reopen()
	check()
}

func TestDerivedJoinValidationDoesNotExecuteExpressions(t *testing.T) {
	s, exec := newCorrectnessSession(t, true)
	exec("CREATE TABLE one_row(id INTEGER PRIMARY KEY); INSERT INTO one_row VALUES(1)")
	for _, query := range []string{
		"SELECT x.v FROM one_row CROSS JOIN (SELECT @n:=@n+1 AS v) x",
		"SELECT x.v FROM one_row LEFT JOIN (SELECT @n:=@n+1 AS v FROM one_row) x ON 1=1",
		"SELECT x.v FROM one_row CROSS JOIN (SELECT q.v AS v FROM (SELECT @n:=@n+1 AS v) q) x",
		"WITH x AS (SELECT @n:=@n+1 AS v) SELECT x.v FROM one_row CROSS JOIN x",
	} {
		t.Run(query, func(t *testing.T) {
			exec := func(query string) *db.ExecResult {
				t.Helper()
				result, err := s.Exec(query)
				if err != nil {
					t.Fatalf("%s: %v", query, err)
				}
				return result
			}
			exec("SET @n=0")
			assertNumericGroupingRows(t, exec(query), [][]int64{{1}})
			assertNumericGroupingRows(t, exec("SELECT @n AS n"), [][]int64{{1}})
			exec("SET @n=0")
			prepared, err := s.Prepare(query)
			if err != nil {
				t.Fatal(err)
			}
			defer prepared.Close()
			if _, err := s.DescribePreparedTypes(context.Background(), prepared, sql.DescribeOptions{}); err != nil {
				t.Fatal(err)
			}
			assertNumericGroupingRows(t, exec("SELECT @n AS n"), [][]int64{{0}})
			for i := 0; i < 2; i++ {
				exec("SET @n=0")
				result, err := prepared.Exec()
				if err != nil {
					t.Fatal(err)
				}
				assertNumericGroupingRows(t, result, [][]int64{{1}})
				assertNumericGroupingRows(t, exec("SELECT @n AS n"), [][]int64{{1}})
			}
		})
	}
	exec("SET @n=0")
	if _, err := s.Exec("SELECT missing FROM one_row CROSS JOIN (SELECT @n:=@n+1 AS v) x"); err == nil {
		t.Fatal("invalid outer column accepted")
	}
	assertNumericGroupingRows(t, exec("SELECT @n AS n"), [][]int64{{0}})
	if err := s.SetDialect(sql.DialectNative); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		result := exec("SELECT x.r AS r FROM one_row CROSS JOIN (SELECT RAND(7) AS r) x")
		if len(result.Rows) != 1 || math.Abs(result.Rows[0]["r"].Real-0.9065021936842261) > 1e-15 {
			t.Fatalf("seeded RAND consumed during validation: %v", result.Rows)
		}
	}
}

func TestAlterFixedBinaryConversionsAndReopen(t *testing.T) {
	for _, tc := range []struct {
		from, to string
		old, new string
	}{
		{"VARBINARY(3)", "BINARY(5)", "6100000000", "6200000000"},
		{"BINARY(3)", "VARBINARY(5)", "610000", "62"},
		{"BINARY(3)", "BINARY(5)", "6100000000", "6200000000"},
	} {
		t.Run(tc.from+"/"+tc.to, func(t *testing.T) {
			s, exec := newCorrectnessSession(t, false)
			exec("CREATE TABLE bytes_table(v " + tc.from + " PRIMARY KEY,id INTEGER,INDEX by_id(id))")
			exec("INSERT INTO bytes_table VALUES(X'61',1)")
			alter := "ALTER TABLE bytes_table ALTER COLUMN v TYPE " + tc.to
			plan := exec("EXPLAIN " + alter)
			for _, row := range plan.Rows {
				if row["work"].Text == "catalog-only" {
					t.Fatal("fixed binary conversion planned as catalog-only")
				}
			}
			exec(alter)
			exec("INSERT INTO bytes_table VALUES(X'62',2)")
			check := func() {
				t.Helper()
				result := exec("SELECT HEX(v) AS bytes FROM bytes_table ORDER BY id")
				if len(result.Rows) != 2 || result.Rows[0]["bytes"].Text != tc.old || result.Rows[1]["bytes"].Text != tc.new {
					t.Fatal(result.Rows)
				}
				result = exec("PRAGMA table_info(bytes_table)")
				if result.Rows[0]["type"].Text != tc.to {
					t.Fatal(result.Rows)
				}
				result = exec("SELECT id FROM bytes_table WHERE v=X'" + tc.old + "'")
				assertNumericGroupingRows(t, result, [][]int64{{1}})
				result = exec("SELECT HEX(v) AS bytes FROM bytes_table WHERE id=2")
				if len(result.Rows) != 1 || result.Rows[0]["bytes"].Text != tc.new {
					t.Fatal(result.Rows)
				}
				if _, err := s.database.CheckIntegrity(); err != nil {
					t.Fatal(err)
				}
			}
			check()
			s.reopen()
			check()
		})
	}
	// Padding can merge primary keys. Both the format and rows must roll back.
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE collisions(v VARBINARY(3) PRIMARY KEY); INSERT INTO collisions VALUES(X'61'),(X'6100')")
	if _, err := s.Exec("ALTER TABLE collisions ALTER COLUMN v TYPE BINARY(3)"); err == nil {
		t.Fatal("padding collision accepted")
	}
	result := exec("PRAGMA table_info(collisions)")
	if result.Rows[0]["type"].Text != "VARBINARY(3)" {
		t.Fatal("failed conversion changed schema", result.Rows)
	}
	assertNumericGroupingRows(t, exec("SELECT LENGTH(v) AS n FROM collisions ORDER BY v"), [][]int64{{1}, {2}})
	s.reopen()
	assertNumericGroupingRows(t, exec("SELECT LENGTH(v) AS n FROM collisions ORDER BY v"), [][]int64{{1}, {2}})
}

func TestRenamedForeignConstraintModesAndPersistence(t *testing.T) {
	for _, tc := range []struct {
		name, definition, old string
	}{
		{"table", "pid INTEGER,CONSTRAINT old_fk FOREIGN KEY(pid) REFERENCES parent(id) DEFERRABLE INITIALLY IMMEDIATE", "old_fk"},
		{"inline", "pid INTEGER CONSTRAINT old_fk REFERENCES parent(id) DEFERRABLE INITIALLY IMMEDIATE", "old_fk"},
		{"automatic", "pid INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY IMMEDIATE", "child_pid_foreign"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, exec := newCorrectnessSession(t, false)
			exec("CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY," + tc.definition + ")")
			exec("BEGIN; SET CONSTRAINTS " + tc.old + " DEFERRED; SAVEPOINT before_rename")
			rename := "ALTER TABLE child RENAME CONSTRAINT " + tc.old + " TO new_fk"
			exec(rename)
			exec("INSERT INTO child VALUES(1,100)") // The active deferred mode follows the rename.
			if _, err := s.Exec("SET CONSTRAINTS new_fk IMMEDIATE"); err == nil {
				t.Fatal("orphan was not validated")
			}
			exec("INSERT INTO parent VALUES(100); SET CONSTRAINTS new_fk IMMEDIATE")
			exec("ROLLBACK TO before_rename")
			if _, err := s.Exec("SET CONSTRAINTS new_fk DEFERRED"); err == nil {
				t.Fatal("rolled-back name still resolves")
			}
			exec("INSERT INTO child VALUES(2,200)") // Savepoint restores the old deferred mode.
			if _, err := s.Exec("SET CONSTRAINTS " + tc.old + " IMMEDIATE"); err == nil {
				t.Fatal("restored constraint failed to validate")
			}
			exec("ROLLBACK")
			exec(rename)
			for pass := 0; pass < 2; pass++ {
				exec("BEGIN")
				if _, err := s.Exec("SET CONSTRAINTS " + tc.old + " DEFERRED"); err == nil {
					t.Fatal("old constraint name still resolves")
				}
				exec("SET CONSTRAINTS new_fk DEFERRED; INSERT INTO child VALUES(1,100)")
				if _, err := s.Exec("COMMIT"); err == nil {
					t.Fatal("deferred orphan committed after rename")
				}
				exec("INSERT INTO parent VALUES(100); SET CONSTRAINTS new_fk IMMEDIATE; COMMIT")
				create := exec("SHOW CREATE TABLE child")
				if !strings.Contains(create.Rows[0]["Create table"].Text, "new_fk") || strings.Contains(create.Rows[0]["Create table"].Text, tc.old) {
					t.Fatal(create.Rows)
				}
				exec("DELETE FROM child; DELETE FROM parent")
				if pass == 0 {
					s.reopen()
				}
			}
		})
	}
}
