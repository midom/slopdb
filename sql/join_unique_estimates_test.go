package sql

import "testing"

func TestJoinUniqueAccessEstimates(t *testing.T) {
	s, _ := statisticsSchema(t, t.TempDir())
	statisticsSQL(t, s, `
		CREATE TABLE src(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, nonunique INTEGER, UNIQUE(a,b));
		CREATE INDEX src_nonunique ON src(nonunique);
		CREATE INDEX src_other_full_key ON src(a,b,nonunique);
		CREATE TABLE other(id INTEGER PRIMARY KEY);
	`)
	for _, tc := range []struct {
		predicate string
		unique    bool
	}{
		{"src.id=3", true},
		{"src.a=2 AND src.b=3", true},
		{"src.a=2 AND src.b=3 AND src.nonunique=4", true},
		{"src.a=2", false},
		{"src.a=2 AND src.b>=3", false},
		{"src.nonunique=3", false},
		{"src.id IN (3,4)", false},
		{"src.a=2 AND src.b IS NULL", false},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			q := "SELECT src.id FROM src JOIN other ON src.id=other.id WHERE " + tc.predicate
			rel := s.makeJoinPlan(statisticsSelect(t, q)).relations[0]
			if rel.uniqueLookup() != tc.unique || (rel.count == 1) != tc.unique {
				t.Fatalf("expected unique=%v, got count=%g unique=%v", tc.unique, rel.count, rel.uniqueLookup())
			}
		})
	}

	// Zero stays zero even when the key imposes an upper bound of one.
	s.stats["src"] = 0
	q := "SELECT src.id FROM src LEFT JOIN other ON src.id=other.id WHERE src.id=3"
	rel := s.makeJoinPlan(statisticsSelect(t, q)).relations[0]
	if !rel.uniqueLookup() || rel.count != 0 {
		t.Fatalf("expected empty unique lookup, got count=%g unique=%v", rel.count, rel.uniqueLookup())
	}
}

func TestJoinUniqueProbeFanout(t *testing.T) {
	s, _ := statisticsSchema(t, t.TempDir())
	statisticsSQL(t, s, `
		CREATE TABLE outer_keys(a INTEGER, b INTEGER);
		CREATE TABLE inner_keys(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, UNIQUE(a,b));
	`)
	s.stats["outer_keys"] = 2
	for _, tc := range []struct {
		predicate string
		want      float64
	}{
		{"p.a=q.a AND p.b=q.b", 1},
		{"p.a=q.a", 500},
		{"p.a=q.a AND p.b IS q.b", 500},
	} {
		query := "SELECT q.id FROM outer_keys p LEFT JOIN inner_keys q ON " + tc.predicate
		plan := s.makeJoinPlan(statisticsSelect(t, query))
		if fanout := plan.fanout(1, 1); fanout != tc.want {
			t.Errorf("%s: estimated fanout=%g want %g", tc.predicate, fanout, tc.want)
		}
	}
	s.stats["inner_keys"] = 0
	q := "SELECT q.id FROM outer_keys p LEFT JOIN inner_keys q ON p.a=q.a AND p.b=q.b"
	plan := s.makeJoinPlan(statisticsSelect(t, q))
	if fanout := plan.fanout(1, 1); fanout != 1 {
		t.Fatalf("empty nullable input should preserve one outer row, got %g", fanout)
	}
}
