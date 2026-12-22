package regression

import (
	"fmt"
	"strings"
	"testing"

	"slopdb/db"
	"slopdb/storage"
)

func TestLeftJoinPreservedInputLookup(t *testing.T) {
	env := newRegressionEnv(t)
	opts := storage.DefaultOptions()
	opts.DisableWALSync = true
	d, err := env.openDatabase(env.path("left-join"), opts)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(query string) *db.ExecResult {
		t.Helper()
		result, err := d.Exec(query)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	exec(`
		CREATE TABLE revision(rev_id INTEGER PRIMARY KEY, rev_actor INTEGER);
		CREATE TABLE content(content_id INTEGER PRIMARY KEY, content_rev INTEGER, content_text_id INTEGER, content_html TEXT);
		CREATE UNIQUE INDEX content_rev_key ON content(content_rev);
		CREATE TABLE text(old_id INTEGER PRIMARY KEY, old_text TEXT);
		CREATE TABLE user(user_id INTEGER PRIMARY KEY, user_name TEXT);
		BEGIN;
	`)
	const rows = 1100
	text, html := strings.Repeat("text ", 100), strings.Repeat("<p>content</p>", 100)
	for start := 1; start <= rows; start += 128 {
		var revisions, content, texts, users []string
		for id := start; id <= rows && id < start+128; id++ {
			revisions = append(revisions, fmt.Sprintf("(%d,%d)", id, id))
			content = append(content, fmt.Sprintf("(%d,%d,%d,'%s')", id, id, id, html))
			texts = append(texts, fmt.Sprintf("(%d,'%s')", id, text))
			users = append(users, fmt.Sprintf("(%d,'editor-%d')", id, id))
		}
		exec("INSERT INTO revision VALUES " + strings.Join(revisions, ","))
		exec("INSERT INTO content VALUES " + strings.Join(content, ","))
		exec("INSERT INTO text VALUES " + strings.Join(texts, ","))
		exec("INSERT INTO user VALUES " + strings.Join(users, ","))
	}
	exec("INSERT INTO revision VALUES (1101,1101); COMMIT;")
	const join = ` FROM revision r
		LEFT JOIN content c ON c.content_rev = r.rev_id
		LEFT JOIN text t ON t.old_id = c.content_text_id
		LEFT JOIN user u ON u.user_id = r.rev_actor`
	const query = `SELECT r.rev_id AS id, COALESCE(c.content_html,'') AS html,
		COALESCE(t.old_text,'') AS body, COALESCE(u.user_name,'') AS editor` + join + " WHERE r.rev_id = ?"

	prepared, err := d.Prepare(query)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	probe, err := d.Prepare("EXPLAIN ANALYZE " + query)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()

	for _, tc := range []struct {
		id                 int64
		html, text, editor string
	}{
		{9, html, text, "editor-9"},
		{1101, "", "", ""},
	} {
		r, err := prepared.Exec(tc.id)
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Rows) != 1 {
			t.Fatalf("revision %d returned %d rows", tc.id, len(r.Rows))
		}
		row := r.Rows[0]
		if row["id"].Int != tc.id || row["html"].Text != tc.html || row["body"].Text != tc.text || row["editor"].Text != tc.editor {
			t.Fatalf("unexpected revision result for %d", tc.id)
		}
	}
	r, err := probe.Exec(9)
	if err != nil {
		t.Fatal(err)
	}
	if r.Profile == nil {
		t.Fatal("missing execution profile")
	}
	probes := map[string]bool{}
	var baseRows, revisionPoints int64
	for _, op := range r.Profile.Operators {
		switch op.Operator {
		case "HashJoin", "SpillHashJoin":
			t.Fatalf("unexpected hash build: %+v", op)
		case "IndexProbeJoin":
			probes[op.Relation] = true
		case "JoinInput":
			if op.Relation == "r" {
				baseRows += op.RowsExamined
			}
		case "PointLookup":
			if op.Relation == "revision" {
				revisionPoints += op.PointLookups
			}
		}
	}
	if baseRows != 1 || revisionPoints != 1 || len(probes) != 3 || !probes["c"] || !probes["t"] || !probes["u"] {
		t.Fatalf("expected one revision lookup and three probes: base=%d points=%d probes=%v, operators=%+v",
			baseRows, revisionPoints, probes, r.Profile.Operators)
	}

	const missing = 9999
	r, err = prepared.Exec(missing)
	if err != nil || len(r.Rows) != 0 {
		t.Fatalf("missing revision returned %v, %v", r, err)
	}
	r, err = probe.Exec(missing)
	if err != nil || r.Profile == nil {
		t.Fatalf("missing revision profile: %v, %v", r, err)
	}
	if r.Profile.PointLookups != 1 || r.Profile.RowsExamined != 0 || r.Profile.IndexEntriesExamined != 0 || r.Profile.Operators[0].RowsReturned != 0 {
		t.Fatalf("missing revision read other inputs: %+v", r.Profile)
	}
	r = exec(`EXPLAIN ANALYZE SELECT r.rev_id FROM revision r LEFT JOIN content c
		ON c.content_rev=r.rev_id AND c.content_html='absent' WHERE r.rev_id=9999`)
	if r.Profile == nil || r.Profile.PointLookups != 1 || r.Profile.RowsExamined != 0 || r.Profile.IndexEntriesExamined != 0 {
		t.Fatalf("missing revision preloaded the filtered right input: %+v", r.Profile)
	}
	// The unfiltered query still benefits from a hash build.
	r = exec("EXPLAIN ANALYZE SELECT r.rev_id" + join)
	for _, op := range r.Profile.Operators {
		if op.Operator == "HashJoin" {
			return
		}
	}
	t.Fatal("unfiltered join chose no hash build")
}

func TestLeftJoinPreservedPredicateSemantics(t *testing.T) {
	s, exec := newCorrectnessSession(t, false)
	exec("CREATE TABLE l(id INTEGER PRIMARY KEY); CREATE TABLE c(rev INTEGER PRIMARY KEY); INSERT INTO l VALUES (0),(1); INSERT INTO c VALUES (0)")
	const join = " FROM l LEFT JOIN c ON c.rev=l.id"
	for _, tc := range []struct {
		query string
		want  [][]int64
	}{
		{"SELECT l.id AS x" + join + " WHERE l.id=0 AND c.rev IS NULL", [][]int64{}},
		{"SELECT l.id AS x" + join + " AND c.rev=1 WHERE l.id=0 AND c.rev IS NULL", [][]int64{{0}}},
		{"SELECT l.id AS x" + join + " WHERE l.id=1 AND c.rev IS NULL", [][]int64{{1}}},
		{"SELECT l.id AS x" + join + " WHERE l.id=0 OR c.rev IS NULL ORDER BY l.id", [][]int64{{0}, {1}}},
		{"SELECT l.id AS x" + join + " WHERE (l.id=0 AND c.rev=0) OR (l.id=1 AND c.rev IS NULL) ORDER BY l.id", [][]int64{{0}, {1}}},
		{"SELECT l.id AS x" + join + " WHERE c.rev IS NULL AND 1/l.id>0", [][]int64{{1}}},
	} {
		checkNumericGroupingAPIs(t, s.Session, tc.query, tc.want)
	}
	for _, query := range []string{
		"SELECT l.id" + join + " WHERE 1/l.id>0 AND l.id=1",
		"SELECT l.id" + join + " AND 1/l.id>0 WHERE l.id=1",
	} {
		if _, err := s.Exec(query); err == nil || !strings.Contains(err.Error(), "division by zero") {
			t.Fatalf("%s: expected division by zero, got %v", query, err)
		}
	}
	for _, tc := range []struct {
		predicate string
		points    int64
	}{
		{"l.id=0 OR c.rev IS NULL", 0},
		{"(l.id=0 AND c.rev=0) OR (l.id=1 AND c.rev IS NULL)", 2},
	} {
		result := exec("EXPLAIN ANALYZE SELECT l.id" + join + " WHERE " + tc.predicate)
		var points int64
		for _, op := range result.Profile.Operators {
			if op.Operator == "PointLookup" && op.Relation == "l" {
				points += op.PointLookups
			}
		}
		if points != tc.points {
			t.Fatalf("%s: preserved-side lookups=%d want %d", tc.predicate, points, tc.points)
		}
	}

	exec("PRAGMA collation='NFC_CI'; CREATE TABLE words(id TEXT PRIMARY KEY); INSERT INTO words VALUES ('AbC')")
	const wordJoin = " FROM words w LEFT JOIN c ON c.rev=0 WHERE "
	result := exec("SELECT w.id AS word" + wordJoin + "w.id='abc'")
	if len(result.Rows) != 1 || result.Rows[0]["word"].Text != "AbC" {
		t.Fatalf("collated key lookup: %v", result.Rows)
	}
	result = exec("EXPLAIN ANALYZE SELECT w.id AS word" + wordJoin + "w.id='abc'")
	if result.Profile == nil || result.Profile.PointLookups == 0 {
		t.Fatal("collated key did not use a point lookup")
	}
	if rows := exec("SELECT w.id AS word" + wordJoin + "BINARY w.id='abc'").Rows; len(rows) != 0 {
		t.Fatalf("binary override matched collated key: %v", rows)
	}
}
