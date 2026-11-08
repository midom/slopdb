package regression

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"slopdb/db"
	"slopdb/sql"
)

func assertNumericGroupingRows(t *testing.T, result *db.ExecResult, want [][]int64) {
	t.Helper()
	got := make([][]int64, len(result.Rows))
	for i, row := range result.Rows {
		got[i] = make([]int64, len(result.Columns))
		for j, column := range result.Columns {
			v, ok := row[column.Name]
			if !ok || v.Null || v.Type != sql.ColInteger {
				t.Fatalf("row %d column %s: expected integer, got %#v", i, column.Name, v)
			}
			got[i][j] = v.Int
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func checkNumericGroupingAPIs(t *testing.T, s *db.Session, query string, want [][]int64) {
	t.Helper()
	result, err := s.Exec(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	assertNumericGroupingRows(t, result, want)
	prepared, err := s.Prepare(query)
	if err != nil {
		t.Fatalf("prepare %s: %v", query, err)
	}
	defer prepared.Close()
	for repeat := 0; repeat < 2; repeat++ {
		result, err = prepared.Exec()
		if err != nil {
			t.Fatalf("prepared %s: %v", query, err)
		}
		assertNumericGroupingRows(t, result, want)
	}
}

func TestExactNumericMembershipJoinsAndDistinct(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE numeric_left(id INTEGER PRIMARY KEY,n DECIMAL(8,2)); CREATE TABLE numeric_right(id INTEGER PRIMARY KEY,n DECIMAL(8,3))")
	exec("INSERT INTO numeric_left VALUES(1,0.5),(2,1.25),(3,0.5),(4,NULL); INSERT INTO numeric_right VALUES(10,0.5),(20,1.25),(30,0.5),(40,NULL)")
	for pass := 0; pass < 2; pass++ {
		for _, dialect := range []sql.Dialect{sql.DialectNative, sql.DialectMySQL, sql.DialectPostgreSQL} {
			if err := s.SetDialect(dialect); err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct {
				query string
				want  [][]int64
			}{
				{"SELECT 1 IN (SELECT CAST(1 AS UNSIGNED)) AS v", [][]int64{{1}}},
				{"SELECT CAST(1 AS DECIMAL(8,2)) IN (SELECT CAST(1 AS DECIMAL(8,3))) AS v", [][]int64{{1}}},
				{"SELECT CAST(0.5 AS REAL) IN (SELECT CAST(0.5 AS DECIMAL(8,3))) AS v", [][]int64{{1}}},
				{"SELECT CAST(0.5 AS REAL) NOT IN (SELECT CAST(0.5 AS DECIMAL(8,3))) AS v", [][]int64{{0}}},
				{"SELECT 9007199254740993 IN (SELECT CAST(9007199254740992 AS REAL)) AS v", [][]int64{{0}}},
				{"SELECT COUNT(*) AS n FROM (SELECT CAST(0.5 AS REAL) AS x UNION SELECT CAST(0.5 AS DECIMAL(8,3)) AS x) u", [][]int64{{1}}},
				{"SELECT COUNT(DISTINCT x) AS n FROM (SELECT CAST(0.5 AS REAL) AS x UNION ALL SELECT CAST(0.5 AS DECIMAL(8,3)) AS x) u", [][]int64{{1}}},
				{"SELECT COUNT(*) AS n FROM (SELECT CAST(0.1 AS REAL) AS x UNION SELECT CAST(0.1 AS DECIMAL(8,3)) AS x) u", [][]int64{{2}}},
				{"SELECT COUNT(*) AS n FROM (SELECT CAST(0.5 AS REAL) AS x INTERSECT SELECT CAST(0.5 AS DECIMAL(8,3)) AS x) u", [][]int64{{1}}},
				{"SELECT COUNT(*) AS n FROM (SELECT CAST(0.5 AS REAL) AS x EXCEPT SELECT CAST(0.5 AS DECIMAL(8,3)) AS x) u", [][]int64{{0}}},
				{"SELECT COUNT(*) AS n FROM (SELECT CAST(0.5 AS REAL) AS x UNION ALL SELECT CAST(0.5 AS DECIMAL(8,3)) AS x) u GROUP BY x", [][]int64{{2}}},
			} {
				t.Run(fmt.Sprintf("pass%d/%s/%s", pass, dialect, tc.query), func(t *testing.T) {
					checkNumericGroupingAPIs(t, s.Session, tc.query, tc.want)
				})
			}
			for _, source := range []string{"numeric_right b", "(SELECT id,n FROM numeric_right) b"} {
				query := "SELECT a.id AS aid,b.id AS bid FROM numeric_left a JOIN " + source + " ON a.n=b.n ORDER BY a.id,b.id"
				t.Run(fmt.Sprintf("pass%d/%s/%s", pass, dialect, source), func(t *testing.T) {
					checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{1, 10}, {1, 30}, {2, 20}, {3, 10}, {3, 30}})
					query = "SELECT COUNT(*) AS n,COUNT(b.id) AS matches FROM numeric_left a LEFT JOIN " + source + " ON a.n=b.n"
					checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{6, 5}})
				})
			}
		}
		if pass == 0 {
			if err := s.SetDialect(sql.DialectNative); err != nil {
				t.Fatal(err)
			}
			exec("CREATE INDEX numeric_right_n ON numeric_right(n)")
			s.reopen()
		}
	}
}

func TestGroupedSourceColumnPrecedenceAndProjection(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE source_n(id INTEGER PRIMARY KEY,n INTEGER); CREATE TABLE ordered_n(id INTEGER,n INTEGER,PRIMARY KEY(n,id)); CREATE TABLE singleton(id INTEGER PRIMARY KEY)")
	exec("INSERT INTO source_n VALUES(1,1),(2,2),(3,3); INSERT INTO ordered_n SELECT * FROM source_n; INSERT INTO singleton VALUES(1)")
	for _, source := range []string{
		"source_n t", "ordered_n t", "source_n t JOIN singleton d ON d.id=1",
		"source_n t CROSS JOIN (SELECT 1 AS id) d", "(SELECT id,n FROM source_n) t",
	} {
		for _, tc := range []struct {
			query string
			want  [][]int64
		}{
			{"SELECT n%2 AS n,COUNT(*) AS c FROM SOURCE GROUP BY n ORDER BY n,c", [][]int64{{0, 1}, {1, 1}, {1, 1}}},
			{"SELECT SUM(n) AS n,COUNT(*) AS c FROM SOURCE GROUP BY n ORDER BY n", [][]int64{{1, 1}, {2, 1}, {3, 1}}},
			{"SELECT n+1 AS n,n AS original,COUNT(*) AS c FROM SOURCE GROUP BY t.n ORDER BY original", [][]int64{{2, 1, 1}, {3, 2, 1}, {4, 3, 1}}},
			{"SELECT n AS original,n+1 AS n,COUNT(*) AS c FROM SOURCE GROUP BY t.n ORDER BY original", [][]int64{{1, 2, 1}, {2, 3, 1}, {3, 4, 1}}},
			{"SELECT n+1 AS n,n AS original,COUNT(*) AS c,ROW_NUMBER() OVER (ORDER BY t.n) AS rn FROM SOURCE GROUP BY t.n ORDER BY original", [][]int64{{2, 1, 1, 1}, {3, 2, 1, 2}, {4, 3, 1, 3}}},
			{"SELECT n%2 AS bucket,COUNT(*) AS c FROM SOURCE GROUP BY bucket ORDER BY bucket", [][]int64{{0, 1}, {1, 2}}},
			{"SELECT n%2 AS n,COUNT(*) AS c FROM SOURCE GROUP BY 1 ORDER BY n", [][]int64{{0, 1}, {1, 2}}},
		} {
			query := strings.ReplaceAll(tc.query, "SOURCE", source)
			t.Run(query, func(t *testing.T) {
				checkNumericGroupingAPIs(t, s.Session, query, tc.want)
			})
		}
	}
	// A small hash-group budget exercises the external aggregation path too.
	budget := int64(256)
	query := "SELECT n+1 AS n,n AS original,COUNT(*) AS c FROM source_n GROUP BY source_n.n ORDER BY original"
	result, err := s.ExecContextWithOptions(context.Background(), query, db.ExecOptions{MemoryBytes: &budget})
	if err != nil {
		t.Fatal(err)
	}
	assertNumericGroupingRows(t, result, [][]int64{{2, 1, 1}, {3, 2, 1}, {4, 3, 1}})
}
