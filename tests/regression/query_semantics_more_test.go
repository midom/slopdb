package regression

import (
	"context"
	"fmt"
	"testing"

	"slopdb/sql"
)

func TestSubqueryMembershipPairwiseCollation(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec("PRAGMA collation='NFC_CI'")
	for _, tc := range []struct {
		left, right string
		want        int64
	}{
		{"BINARY 'A'", "'A'", 1},
		{"BINARY 'a'", "'A'", 0},
		{"'A'", "BINARY 'A'", 1},
		{"'a'", "BINARY 'A'", 0},
		{"'a' COLLATE utf8_bin", "'A'", 0},
		{"'A' COLLATE utf8_bin", "'A'", 1},
		{"'a'", "'A' COLLATE utf8_bin", 0},
		{"'A'", "'A' COLLATE utf8_bin", 1},
		{"'a' COLLATE utf8_general_ci", "'A' COLLATE utf8_bin", 1},
	} {
		t.Run(tc.left+"/"+tc.right, func(t *testing.T) {
			query := fmt.Sprintf("SELECT %s=%s AS equality,%s IN (SELECT %s) AS present,%s NOT IN (SELECT %s) AS absent", tc.left, tc.right, tc.left, tc.right, tc.left, tc.right)
			checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{tc.want, tc.want, 1 - tc.want}})
		})
	}
	exec("CREATE TABLE membership_enum(v ENUM('one','two')); INSERT INTO membership_enum VALUES('one'),('two')")
	checkNumericGroupingAPIs(t, s.Session, "SELECT v=1 AS equality,v IN (SELECT 1) AS present,1 IN (SELECT v FROM membership_enum) AS reverse FROM membership_enum ORDER BY v", [][]int64{{1, 1, 1}, {0, 0, 1}})
	for _, query := range []string{
		"SELECT BINARY 'A' IN (SELECT 'A' UNION ALL SELECT NULL) AS v",
		"SELECT BINARY 'a' NOT IN (SELECT 'A' WHERE 0) AS v",
		"SELECT (BINARY 'a' IN (SELECT 'A' UNION ALL SELECT NULL)) IS NULL AS v",
		"SELECT (BINARY 'a' NOT IN (SELECT 'A' UNION ALL SELECT NULL)) IS NULL AS v",
		"SELECT (NULL IN (SELECT BINARY 'A')) IS NULL AS v",
	} {
		checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{1}})
	}
	checkNumericGroupingAPIs(t, s.Session, "SELECT x.v IN (SELECT 'A') AS v FROM (SELECT BINARY 'A' AS v UNION ALL SELECT 'a') x", [][]int64{{1}, {1}})
}

func TestMySQLSubqueryMembershipMixedTypes(t *testing.T) {
	s, exec := newCorrectnessSession(t, true)
	exec("PRAGMA collation='NFC_CI'")
	for _, query := range []string{
		"SELECT 'a' IN (SELECT 'A') AS v",
		"SELECT 'A' IN (SELECT CAST('A' AS BINARY)) AS v",
		"SELECT 'a' NOT IN (SELECT CAST('A' AS BINARY)) AS v",
		"SELECT CAST('A' AS BINARY) NOT IN (SELECT 'a') AS v",
		"SELECT 'a' IN (SELECT CAST('A' AS BINARY) UNION ALL SELECT 'A') AS v",
		"SELECT 5 IN (SELECT '05' UNION ALL SELECT 'x') AS v",
		"SELECT '05' IN (SELECT 5) AS v",
		"SELECT 9 NOT IN (SELECT '05') AS v",
		"SELECT (9 NOT IN (SELECT '05' UNION ALL SELECT NULL)) IS NULL AS v",
	} {
		checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{1}})
	}
}

func TestRecursiveCTEStaticDescriptionAndDerivedJoin(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE one_row(id INTEGER PRIMARY KEY); INSERT INTO one_row VALUES(1)")
	for _, names := range []string{"", "(n)"} {
		cte := "WITH RECURSIVE numbers" + names + " AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM numbers WHERE n<3) SELECT n FROM numbers"
		for _, query := range []string{cte + " ORDER BY n", "SELECT x.n AS n FROM one_row CROSS JOIN (" + cte + ") x ORDER BY x.n"} {
			t.Run(query, func(t *testing.T) {
				checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{1}, {2}, {3}})
				prepared, err := s.Prepare(query)
				if err != nil {
					t.Fatal(err)
				}
				defer prepared.Close()
				desc, err := s.DescribePreparedTypes(context.Background(), prepared, sql.DescribeOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if len(desc.Results) != 1 || desc.Results[0].ColType != sql.ColInteger {
					t.Fatalf("recursive integer output has incorrect metadata: %+v", desc.Results)
				}
			})
		}
	}
	query := "WITH numbers AS (SELECT 'outer' AS unused) SELECT x.n AS n FROM one_row CROSS JOIN (WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM numbers WHERE n<3) SELECT n FROM numbers) x ORDER BY x.n"
	checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{1}, {2}, {3}})
	prepared, err := s.Prepare(query)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	if _, err := s.DescribePreparedTypes(context.Background(), prepared, sql.DescribeOptions{}); err != nil {
		t.Fatal(err)
	}
	exec("CREATE TABLE later(n INTEGER); INSERT INTO later VALUES(9)")
	for _, invalid := range []string{
		"WITH early AS (SELECT n FROM later),later AS (SELECT 1 AS n) SELECT n FROM early",
		"WITH numbers(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM numbers WHERE n<3) SELECT n FROM numbers",
		"WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT SUM(n) FROM numbers) SELECT n FROM numbers",
	} {
		if _, err := s.Exec(invalid); err == nil {
			t.Fatalf("unsupported CTE accepted: %s", invalid)
		}
		p, err := s.Prepare(invalid)
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.DescribePreparedTypes(context.Background(), p, sql.DescribeOptions{})
		_ = p.Close()
		if err == nil {
			t.Fatalf("description accepted unsupported CTE: %s", invalid)
		}
	}
}

func TestNestedSubqueryDescriptionUsesNearestScope(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE outer_scope(v TEXT); INSERT INTO outer_scope VALUES('outer')")
	exec("CREATE TABLE inner_scope(v BIGINT); INSERT INTO inner_scope VALUES(42)")
	for _, reference := range []string{"v", "a.v"} {
		query := "SELECT (SELECT (SELECT " + reference + ") FROM inner_scope a) AS picked FROM outer_scope a"
		t.Run(reference, func(t *testing.T) {
			checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{42}})
			prepared, err := s.Prepare(query)
			if err != nil {
				t.Fatal(err)
			}
			defer prepared.Close()
			desc, err := s.DescribePreparedTypes(context.Background(), prepared, sql.DescribeOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if len(desc.Results) != 1 || desc.Results[0].ColType != sql.ColInteger {
				t.Fatalf("nearest integer column described using outer TEXT: %+v", desc.Results)
			}
		})
	}
	prepared, err := s.Prepare("SELECT (SELECT (SELECT v=?) FROM inner_scope) AS equal FROM outer_scope")
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	desc, err := s.DescribePreparedTypes(context.Background(), prepared, sql.DescribeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(desc.Parameters) != 1 || desc.Parameters[0].Kind != sql.TypeInt64 {
		t.Fatalf("parameter inherited shadowed TEXT type: %+v", desc.Parameters)
	}
	result, err := prepared.Exec(42)
	if err != nil {
		t.Fatal(err)
	}
	assertNumericGroupingRows(t, result, [][]int64{{1}})
}

func TestCTEDescriptionShadowsBuiltinRelations(t *testing.T) {
	s, _ := newCorrectnessSession(t, false)
	for _, name := range []string{"sqlite_master", "sqlite_stat1"} {
		t.Run(name, func(t *testing.T) {
			query := "WITH " + name + " AS (SELECT 42 AS n) SELECT n FROM " + name
			checkNumericGroupingAPIs(t, s.Session, query, [][]int64{{42}})
			prepared, err := s.Prepare(query)
			if err != nil {
				t.Fatal(err)
			}
			defer prepared.Close()
			desc, err := s.DescribePreparedTypes(context.Background(), prepared, sql.DescribeOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if len(desc.Results) != 1 || desc.Results[0].ColType != sql.ColInteger {
				t.Fatalf("CTE was described using built-in relation: %+v", desc.Results)
			}
		})
	}
}
