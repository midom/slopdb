package regression

import (
	"fmt"
	"testing"
)

func TestJoinFavorsUsableIndexes(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec(`
		CREATE TABLE lookup_rows(id INTEGER PRIMARY KEY, unique_key INTEGER, regular_key INTEGER, unindexed_key INTEGER);
		CREATE UNIQUE INDEX lookup_unique ON lookup_rows(unique_key);
		CREATE INDEX lookup_regular ON lookup_rows(regular_key);
		CREATE TABLE small_input(id INTEGER PRIMARY KEY);
		CREATE TABLE medium_input(id INTEGER PRIMARY KEY);
		CREATE TABLE wide_input(id INTEGER PRIMARY KEY);
		WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM numbers WHERE n<1000)
			INSERT INTO lookup_rows SELECT n,n,n,n FROM numbers;
		INSERT INTO small_input SELECT id FROM lookup_rows WHERE id<=125;
		INSERT INTO medium_input SELECT id FROM lookup_rows WHERE id<=400;
		INSERT INTO wide_input SELECT id FROM lookup_rows WHERE id<=650;
		ANALYZE small_input;
		ANALYZE medium_input;
		ANALYZE wide_input;
	`)

	for _, analyzed := range []bool{false, true} {
		if analyzed {
			exec("ANALYZE lookup_rows")
		}
		for _, tc := range []struct {
			left, key, operator string
			rows                int64
		}{
			{"small_input", "regular_key", "IndexProbeJoin", 125},
			{"medium_input", "unique_key", "IndexProbeJoin", 400},
			{"medium_input", "id", "IndexProbeJoin", 400},
			{"medium_input", "unindexed_key", "HashJoin", 400},
			{"wide_input", "unique_key", "HashJoin", 650},
		} {
			t.Run(fmt.Sprintf("right_analyzed=%v/%s/%s", analyzed, tc.left, tc.key), func(t *testing.T) {
				query := fmt.Sprintf("SELECT COUNT(*) AS n,SUM(r.id) AS total FROM %s l LEFT JOIN lookup_rows r ON r.%s=l.id", tc.left, tc.key)
				result, err := s.Exec(query)
				if err != nil {
					t.Fatal(err)
				}
				wantTotal := tc.rows * (tc.rows + 1) / 2
				if len(result.Rows) != 1 || result.Rows[0]["n"].Int != tc.rows || result.Rows[0]["total"].Int != wantTotal {
					t.Fatalf("expected count=%d sum=%d, got %v", tc.rows, wantTotal, result.Rows)
				}
				explained, err := s.Exec("EXPLAIN ANALYZE " + query)
				if err != nil {
					t.Fatal(err)
				}
				profile := explained.Profile
				if profile == nil {
					t.Fatal("missing execution profile")
				}
				for _, op := range profile.Operators {
					if op.Relation == "r" && op.Operator == tc.operator {
						return
					}
				}
				t.Fatalf("expected %s, got %+v", tc.operator, profile.Operators)
			})
		}
	}
}
