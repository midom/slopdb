package regression

import (
	"strings"
	"testing"

	"slopdb/db"
)

func TestWindowBudgetsIncludeExpressionsAndResults(t *testing.T) {
	s, exec := newCorrectnessSession(t, true)
	exec("CREATE TABLE budget_rows(id INTEGER PRIMARY KEY); INSERT INTO budget_rows VALUES(1),(2),(3)")
	budget := int64(8192)
	for _, query := range []string{
		"SELECT MAX(REPEAT('x',8192)) OVER(ORDER BY id) FROM budget_rows",
		"SELECT MIN(REPEAT('x',8192)) OVER(ORDER BY id) FROM budget_rows",
		"SELECT COUNT(REPEAT('x',8192)) OVER(ORDER BY id) FROM budget_rows",
		"SELECT ROW_NUMBER() OVER(PARTITION BY REPEAT('x',8192) ORDER BY id) FROM budget_rows",
		"SELECT ROW_NUMBER() OVER(ORDER BY REPEAT('x',8192)) FROM budget_rows",
	} {
		if _, err := s.ExecWithOptions(query, db.ExecOptions{MemoryBytes: &budget}); err == nil || !strings.Contains(err.Error(), "window") {
			t.Errorf("unbounded window expression: %s: %v", query, err)
		}
	}
	result, err := s.ExecWithOptions("SELECT id,MAX(id) OVER(ORDER BY id) AS largest FROM budget_rows ORDER BY id", db.ExecOptions{MemoryBytes: &budget})
	if err != nil {
		t.Fatal(err)
	}
	assertNumericGroupingRows(t, result, [][]int64{{1, 1}, {2, 2}, {3, 3}})
	budget = 20000
	one := "SELECT FIRST_VALUE(REPEAT('a',2048)) OVER(ORDER BY id) AS a FROM budget_rows"
	if result, err := s.ExecWithOptions(one, db.ExecOptions{MemoryBytes: &budget}); err != nil || len(result.Rows) != 3 || len(result.Rows[0]["a"].Text) != 2048 {
		t.Fatal("one bounded window should fit", result, err)
	}
	two := "SELECT FIRST_VALUE(REPEAT('a',2048)) OVER(ORDER BY id) AS a,FIRST_VALUE(REPEAT('b',2048)) OVER(ORDER BY id) AS b FROM budget_rows"
	if _, err := s.ExecWithOptions(two, db.ExecOptions{MemoryBytes: &budget}); err == nil || !strings.Contains(err.Error(), "window") {
		t.Fatal("earlier window results were omitted from the working budget", err)
	}
}

func TestWindowBudgetStopsProducingOversizedDefaults(t *testing.T) {
	s, exec := newCorrectnessSession(t, true)
	exec("CREATE TABLE default_rows(id INTEGER PRIMARY KEY); INSERT INTO default_rows VALUES(1),(2),(3); SET @calls=0")
	budget := int64(8192)
	query := "SELECT LAG(id,999,REPEAT('x',8192+0*(@calls:=@calls+1))) OVER(ORDER BY id) FROM default_rows"
	if _, err := s.ExecWithOptions(query, db.ExecOptions{MemoryBytes: &budget}); err == nil || !strings.Contains(err.Error(), "window results") {
		t.Fatal(err)
	}
	assertNumericGroupingRows(t, exec("SELECT @calls AS calls"), [][]int64{{1}})
}
