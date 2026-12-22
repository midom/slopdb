package regression

import (
	"fmt"
	"strings"
	"testing"

	"slopdb/db"
)

func TestWindowNavigationEvaluatesEachInputOnce(t *testing.T) {
	s, exec := newCorrectnessSession(t, true)
	exec("CREATE TABLE navigation(id INTEGER PRIMARY KEY); INSERT INTO navigation VALUES(1),(2),(3)")
	for _, tc := range []struct {
		function, extra, frame string
		want                   []int64
	}{
		{"FIRST_VALUE", "", "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", []int64{1, 1, 1}},
		{"LAST_VALUE", "", "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", []int64{3, 3, 3}},
		{"NTH_VALUE", ",2", "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", []int64{2, 2, 2}},
		{"LAG", "", "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", []int64{-1, 1, 2}},
		{"LEAD", "", "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", []int64{2, 3, -1}},
		{"FIRST_VALUE", "", "1 PRECEDING AND CURRENT ROW", []int64{1, 1, 2}},
	} {
		t.Run(tc.function+"/"+tc.frame, func(t *testing.T) {
			query := fmt.Sprintf("SELECT id,COALESCE(%s((@n:=@n+1)%s) OVER(ORDER BY id ROWS BETWEEN %s),-1) AS value FROM navigation ORDER BY id", tc.function, tc.extra, tc.frame)
			want := make([][]int64, len(tc.want))
			for i, v := range tc.want {
				want[i] = []int64{int64(i + 1), v}
			}
			p, err := s.Prepare(query)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			for pass := 0; pass < 3; pass++ {
				if _, err := s.Exec("SET @n=0"); err != nil {
					t.Fatal(err)
				}
				var result *db.ExecResult
				if pass == 0 {
					result, err = s.Exec(query)
				} else {
					result, err = p.Exec()
				}
				if err != nil {
					t.Fatal(err)
				}
				assertNumericGroupingRows(t, result, want)
				result, err = s.Exec("SELECT @n AS count")
				if err != nil {
					t.Fatal(err)
				}
				assertNumericGroupingRows(t, result, [][]int64{{3}})
			}
		})
	}
	exec("SET @n=0")
	assertNumericGroupingRows(t, exec("SELECT FIRST_VALUE(@n:=@n+1) OVER(ORDER BY id DESC) AS value FROM navigation ORDER BY id"), [][]int64{{3}, {3}, {3}})
	assertNumericGroupingRows(t, exec("SELECT @n AS count"), [][]int64{{3}})
	for _, function := range []string{"FIRST_VALUE", "LAST_VALUE", "LAG", "LEAD", "NTH_VALUE"} {
		extra := ""
		if function == "NTH_VALUE" {
			extra = ",2"
		}
		for _, badRow := range []int{1, 3} {
			query := fmt.Sprintf("SELECT %s(CASE WHEN id=%d THEN 1/0 ELSE id END%s) OVER(ORDER BY id) FROM navigation", function, badRow, extra)
			if _, err := s.Exec(query); err == nil {
				t.Fatalf("navigation skipped invalid input: %s", query)
			}
		}
	}
	budget := int64(8192)
	if _, err := s.ExecWithOptions("SELECT FIRST_VALUE(REPEAT('x',8192)) OVER(ORDER BY id) FROM navigation", db.ExecOptions{MemoryBytes: &budget}); err == nil || !strings.Contains(err.Error(), "window arguments") {
		t.Fatalf("cached arguments exceeded their memory budget: %v", err)
	}
}

func triggerReferenceBodies() []struct{ name, body string } {
	return []struct{ name, body string }{
		{"named_window", "INSERT INTO audit SELECT FIRST_VALUE(id) OVER w FROM inputs WINDOW w AS (ORDER BY CASE WHEN NEW.v>0 THEN id ELSE -id END) LIMIT 1"},
		{"window_subquery", "INSERT INTO audit SELECT FIRST_VALUE(id) OVER w FROM inputs WINDOW w AS (ORDER BY CASE WHEN (SELECT NEW.v)>0 THEN id ELSE -id END) LIMIT 1"},
		{"scalar", "INSERT INTO audit VALUES((SELECT CASE WHEN NEW.v>0 THEN 1 ELSE 2 END))"},
		{"exists", "INSERT INTO audit SELECT CASE WHEN EXISTS(SELECT 1 WHERE NEW.v>0) THEN 1 ELSE 2 END"},
		{"derived", "INSERT INTO audit SELECT x.n FROM (SELECT CASE WHEN NEW.v>0 THEN 1 ELSE 2 END AS n) x"},
		{"cte", "INSERT INTO audit WITH x AS(SELECT CASE WHEN NEW.v>0 THEN 1 ELSE 2 END AS n) SELECT n FROM x"},
		{"compound", "INSERT INTO audit SELECT 1 WHERE NEW.v>0 UNION ALL SELECT 2 WHERE NEW.v<=0"},
	}
}

func newTriggerReferenceSession(t *testing.T, body string) (*correctnessSession, func(string) *db.ExecResult) {
	t.Helper()
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE source(id INTEGER PRIMARY KEY,v INTEGER); CREATE TABLE inputs(id INTEGER PRIMARY KEY); INSERT INTO inputs VALUES(1),(2); CREATE TABLE audit(n INTEGER)")
	exec("CREATE TRIGGER capture AFTER INSERT ON source BEGIN " + body + "; END")
	return s, exec
}

func TestTriggerNestedColumnDependencies(t *testing.T) {
	for _, tc := range triggerReferenceBodies() {
		t.Run(tc.name, func(t *testing.T) {
			s, exec := newTriggerReferenceSession(t, tc.body)
			exec("INSERT INTO source VALUES(1,1)")
			assertNumericGroupingRows(t, exec("SELECT n FROM audit"), [][]int64{{1}})
			if _, err := s.Exec("ALTER TABLE source DROP COLUMN v"); err == nil {
				t.Fatal("DROP COLUMN ignored a nested trigger dependency")
			}
			exec("INSERT INTO source VALUES(2,-1)")
			assertNumericGroupingRows(t, exec("SELECT n FROM audit ORDER BY n"), [][]int64{{1}, {2}})
			exec("ALTER TABLE source DROP COLUMN v CASCADE")
			exec("INSERT INTO source VALUES(3)")
			assertNumericGroupingRows(t, exec("SELECT n FROM audit ORDER BY n"), [][]int64{{1}, {2}})
			s.reopen()
			exec("INSERT INTO source VALUES(4)")
			assertNumericGroupingRows(t, exec("SELECT n FROM audit ORDER BY n"), [][]int64{{1}, {2}})
		})
	}
}

func TestTriggerNestedColumnRename(t *testing.T) {
	for _, tc := range triggerReferenceBodies() {
		t.Run(tc.name, func(t *testing.T) {
			s, exec := newTriggerReferenceSession(t, tc.body)
			exec("BEGIN; SAVEPOINT before_rename; ALTER TABLE source RENAME COLUMN v TO renamed; ROLLBACK TO before_rename; COMMIT")
			exec("INSERT INTO source VALUES(1,-1)")
			assertNumericGroupingRows(t, exec("SELECT n FROM audit"), [][]int64{{2}})
			exec("ALTER TABLE source RENAME COLUMN v TO renamed")
			exec("INSERT INTO source VALUES(2,1)")
			assertNumericGroupingRows(t, exec("SELECT n FROM audit ORDER BY n"), [][]int64{{1}, {2}})
			s.reopen()
			exec("INSERT INTO source VALUES(3,-1)")
			assertNumericGroupingRows(t, exec("SELECT n FROM audit ORDER BY n"), [][]int64{{1}, {2}, {2}})
		})
	}
}
