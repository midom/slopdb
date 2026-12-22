package db

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestNaturalFulltextJoinWorkAndRanking(t *testing.T) {
	d, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	objectExec(t, d, `
		CREATE TABLE page_fts(page_id INTEGER PRIMARY KEY,title TEXT,body TEXT);
		CREATE FULLTEXT INDEX ft ON page_fts(title,body) WITH (min_token_length=1);
		CREATE TABLE page(page_id INTEGER PRIMARY KEY,page_title TEXT,visible INTEGER);
	`)
	var docs, pages []string
	for i := 1; i <= 120; i++ {
		terms := []string{"biden café ", "Obáma obama ", "Obáma biden "}[i%3]
		docs = append(docs, fmt.Sprintf("(%d,'Article %d','%s')", i, i, terms+strings.Repeat("archived βικιπαίδεια document ", 200)))
		if i%7 != 0 {
			pages = append(pages, fmt.Sprintf("(%d,'Page %d',%d)", i, i, i%3))
		}
	}
	objectExec(t, d, "INSERT INTO page_fts VALUES "+strings.Join(docs, ","))
	objectExec(t, d, "INSERT INTO page VALUES "+strings.Join(pages, ","))
	const match = "MATCH(f.title,f.body) AGAINST('obama biden obama')"
	const join = " FROM page_fts f JOIN page p ON p.page_id=f.page_id WHERE "
	const residual = " AND p.visible>0"
	unranked := "SELECT p.page_id AS id,p.page_title" + join + match + residual
	baseline := "SELECT p.page_id AS id,p.page_title" + join + "(" + match + " OR 0=1)" + residual
	fastRows := objectExec(t, d, unranked+" ORDER BY p.page_id").Rows
	slowRows := objectExec(t, d, baseline+" ORDER BY p.page_id").Rows
	if len(fastRows) <= 55 || !reflect.DeepEqual(fastRows, slowRows) {
		t.Fatalf("unranked membership: got %d, want %d", len(fastRows), len(slowRows))
	}
	limited := objectExec(t, d, unranked+" LIMIT 50 OFFSET 5")
	if !reflect.DeepEqual(limited.Rows, fastRows[5:55]) {
		t.Fatal("missing and rejected pages consumed result slots")
	}
	readMetrics := func(r *ExecResult) map[string]int64 {
		t.Helper()
		if r.Profile == nil {
			t.Fatal("missing query profile")
		}
		counts := make(map[string]int64)
		for _, op := range r.Profile.Operators {
			counts[op.Operator] += op.RowsExamined + op.IndexEntriesExamined
			counts[op.Operator+"/out"] += op.RowsReturned
			counts[op.Operator+"/peak"] = max(counts[op.Operator+"/peak"], op.PeakBufferedRows)
			if op.Operator == "FulltextBodyRead" || op.Operator == "FulltextDocumentAnalyzer" ||
				op.Relation == "page_fts" && op.Operator == "PointLookup" {
				t.Fatalf("search read/analyzed a full-text body: %+v", op)
			}
		}
		return counts
	}
	p := objectExec(t, d, "EXPLAIN ANALYZE "+unranked+" LIMIT 50 OFFSET 5")
	counts := readMetrics(p)
	if counts["FulltextIndex/out"] != 55 || counts["FulltextJoinProbe"] <= 55 || counts["FulltextJoinProbe"] >= 120 ||
		counts["FulltextPostings"] == 0 || counts["FulltextCorpus"] != 0 || counts["FulltextScore"] != 0 ||
		counts["FulltextQueryAnalyzer"] != 1 {
		t.Fatalf("unranked work: %v", counts)
	}
	p = objectExec(t, d, "EXPLAIN ANALYZE SELECT p.page_id FROM page_fts f JOIN page p ON p.page_id=f.page_id WHERE "+match+" AND p.page_id>0 LIMIT 50")
	if counts = readMetrics(p); counts["FulltextJoinProbe/out"] != 50 {
		t.Fatalf("unexpected successful page probes: %v", counts)
	}
	count := objectExec(t, d, "SELECT COUNT(*) AS n"+join+match+residual)
	if len(count.Rows) != 1 || count.Rows[0]["n"].Int != int64(len(fastRows)) {
		t.Fatalf("unexpected postings count: %v", count.Rows)
	}
	p = objectExec(t, d, "EXPLAIN ANALYZE SELECT COUNT(*) AS n"+join+match+residual)
	if counts = readMetrics(p); counts["FulltextCorpus"] != 0 || counts["FulltextScore"] != 0 {
		t.Fatalf("count-only search calculated relevance: %v", counts)
	}

	alias := "SELECT p.page_id AS id," + match + " AS relevance" + join + match + residual + " ORDER BY relevance DESC,p.page_id LIMIT 50"
	direct := "SELECT p.page_id AS id," + match + " AS relevance" + join + match + residual + " ORDER BY " + match + " DESC,p.page_id LIMIT 50"
	control := "SELECT p.page_id AS id," + match + " AS relevance" + join + "(" + match + " OR 0=1)" + residual + " ORDER BY relevance DESC,p.page_id LIMIT 50"
	want := objectExec(t, d, control).Rows
	for _, q := range []string{alias, direct} {
		got := objectExec(t, d, q).Rows
		if len(got) != 50 || len(got) != len(want) {
			t.Fatalf("ranked query returned %d rows", len(got))
		}
		for i := range got {
			if got[i]["id"].Int != want[i]["id"].Int ||
				math.Abs(got[i]["relevance"].Real-want[i]["relevance"].Real) > 1e-12 {
				t.Fatalf("row %d: got %v, want %v", i, got[i], want[i])
			}
		}
		p := objectExec(t, d, "EXPLAIN ANALYZE "+q)
		counts = readMetrics(p)
		if counts["FulltextScore"] != 120 || counts["TopK/out"] != 50 || counts["TopK/peak"] != 50 || counts["FulltextCorpus"] != 120 ||
			counts["FulltextQueryAnalyzer"] != 1 || counts["FulltextPostings"] != 160 {
			t.Fatalf("ranked work: %v", counts)
		}
	}
	budget := int64(2048)
	spilled, err := d.ExecWithOptions(direct, ExecOptions{MemoryBytes: &budget})
	if err != nil || !reflect.DeepEqual(spilled.Rows, want) {
		t.Fatalf("spilled ranked results differ: %v", err)
	}
	p, err = d.ExecWithOptions("EXPLAIN ANALYZE "+direct, ExecOptions{MemoryBytes: &budget})
	if err != nil || p.Profile == nil || p.Profile.SpillRuns == 0 {
		t.Fatalf("missing ranked spill: %v", err)
	}
	readMetrics(p)
}

func TestNaturalFulltextPreparedBindingsAndSavepoints(t *testing.T) {
	d, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	objectExec(t, d, "CREATE TABLE docs(id INTEGER PRIMARY KEY,body TEXT); "+
		"CREATE FULLTEXT INDEX ft ON docs(body) WITH (min_token_length=4,stopword_mode='custom',stopwords='[\"stop\"]'); "+
		"INSERT INTO docs VALUES(1,'Óbama'),(2,'Biden'),(3,'stop foo')")
	s, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	stmt, err := s.Prepare("SELECT id FROM docs WHERE MATCH(body) AGAINST (?) ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stmt.Close() })
	check := func(term any, want ...int64) {
		t.Helper()
		r, err := stmt.Exec(term)
		if err != nil || len(r.Rows) != len(want) {
			t.Fatalf("%v: got %v, %v; want %v", term, r, err, want)
		}
		for i, id := range want {
			if r.Rows[i]["id"].Int != id {
				t.Fatalf("%v: got %v, want %v", term, r.Rows, want)
			}
		}
	}
	for _, term := range []any{nil, "", "stop foo", "missing"} {
		check(term)
	}
	check("obama", 1)
	check("BIDEN", 2)
	check("obama biden obama", 1, 2)
	ranked, err := s.Prepare("SELECT id,MATCH(body) AGAINST (?) AS score FROM docs WHERE MATCH(body) AGAINST (?) ORDER BY score DESC,id")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ranked.Close() })
	for _, tc := range []struct {
		score, filter string
		id            int64
		positive      bool
	}{
		{"obama", "obama", 1, true},
		{"biden", "obama", 1, false},
		{"biden", "biden", 2, true},
	} {
		r, err := ranked.Exec(tc.score, tc.filter)
		if err != nil || len(r.Rows) != 1 || r.Rows[0]["id"].Int != tc.id || (r.Rows[0]["score"].Real > 0) != tc.positive {
			t.Fatalf("score=%q filter=%q: got %v, %v", tc.score, tc.filter, r, err)
		}
	}
	neighbors := isolationExec(t, s, "SELECT a.id AS id,MATCH(b.body) AGAINST('obama') AS score FROM docs a JOIN docs b ON a.id<>b.id WHERE MATCH(a.body) AGAINST('obama') AND b.id=2")
	if len(neighbors.Rows) != 1 || neighbors.Rows[0]["id"].Int != 1 || neighbors.Rows[0]["score"].Real != 0 {
		t.Fatalf("MATCH score reused across aliases: %v", neighbors.Rows)
	}
	isolationExec(t, s, "BEGIN ISOLATION LEVEL REPEATABLE READ; SAVEPOINT initial")
	check("obama", 1) // Establish the consistent view before the other session writes.
	objectExec(t, d, "UPDATE docs SET body='archived' WHERE id=1")
	check("obama", 1)
	isolationExec(t, s, "UPDATE docs SET body='new archived item' WHERE id=1")
	check("obama")
	isolationExec(t, s, "UPDATE docs SET body='Óbama new' WHERE id=2")
	check("obama", 2)
	isolationExec(t, s, "ROLLBACK TO initial")
	check("obama", 1)
	check("biden", 2)
	isolationExec(t, s, "COMMIT")
	check("obama")
}

func TestFulltextFieldRankingVersionAndReopen(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	objectExec(t, d, `
		CREATE TABLE docs(id INTEGER PRIMARY KEY,title TEXT,body TEXT);
		INSERT INTO docs VALUES
			(1,'Barack Obama','Biographical article'),
			(2,'Washington politics','Obama Obama Obama Obama unrelated long article'),
			(3,'Obama Biden','Presidential election'),
			(4,'Obama election','Presidential Biden election'),
			(5,'Biden','Independent related article'),
			(6,NULL,NULL);
	`)
	if _, err := d.Exec("CREATE FULLTEXT INDEX invalid ON docs(title,body) WITH (ranking='bm25f',field_weights='[3]')"); err == nil {
		t.Fatal("accepted a field weight vector with the wrong length")
	}
	create := "CREATE FULLTEXT INDEX ft ON docs(title,body) WITH (ranking='bm25f',field_weights='[4,1]',bm25_b=0.5,bm25_k1=1.3)"
	checkRank := func() []int64 {
		t.Helper()
		const match = "MATCH(title,body) AGAINST('obama biden')"
		const query = "SELECT id," + match + " AS score FROM docs WHERE "
		const order = " ORDER BY score DESC,id"
		result := objectExec(t, d, query+match+order)
		materialized := objectExec(t, d, query+"("+match+" OR 0=1)"+order)
		if len(result.Rows) != 5 || len(materialized.Rows) != 5 || result.Rows[0]["id"].Int != 3 {
			t.Fatalf("unexpected field ranking: %v", result.Rows)
		}
		ranks := make([]int64, 0, 5)
		for i, row := range result.Rows {
			ref := materialized.Rows[i]
			if row["id"].Int != ref["id"].Int || math.Abs(row["score"].Real-ref["score"].Real) > 1e-12 {
				t.Fatalf("index and analyzed field scores differ: %v, %v", row, ref)
			}
			ranks = append(ranks, row["id"].Int)
		}
		result = objectExec(t, d, "SELECT id FROM docs WHERE MATCH(title,body) AGAINST('obama') ORDER BY MATCH(title,body) AGAINST('obama') DESC,id")
		var exact, body int
		for i, row := range result.Rows {
			switch row["id"].Int {
			case 1:
				exact = i + 1
			case 2:
				body = i + 1
			}
		}
		if exact == 0 || body == 0 || exact >= body {
			t.Fatalf("title did not outrank repeated body hits: %v", result.Rows)
		}
		return ranks
	}

	reached, release := onlineBarrier(t, d, "scanned")
	done := onlineStart(t, d, context.Background(), create)
	onlineReached(t, reached)
	objectExec(t, d, "UPDATE docs SET body='Presidential election alliance' WHERE id=3;INSERT INTO docs VALUES(7,'Archives','historical records')")
	release()
	if err := onlineWait(t, done); err != nil {
		t.Fatal(err)
	}
	want := checkRank()
	objectExec(t, d, "ALTER INDEX ft REBUILD; VACUUM")
	if _, err := d.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := checkRank(); !reflect.DeepEqual(got, want) {
		t.Fatalf("field ranking changed on reopen: %v, want %v", got, want)
	}
	if _, err := d.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
}

func TestFulltextDirectSortMaterializesFallbackKeys(t *testing.T) {
	d, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	objectExec(t, d, "CREATE TABLE docs(id INTEGER PRIMARY KEY,body TEXT,FULLTEXT KEY ft(body));"+
		"INSERT INTO docs VALUES(1,'quasar star'),(2,'quasar quasar'),(3,'nebula'),(4,'quasar star')")
	const expr = "MATCH(body) AGAINST('quasar')"
	const query = "SELECT id," + expr + " AS score FROM docs WHERE id>0 ORDER BY "
	alias := objectExec(t, d, query+"score DESC,id")
	direct := objectExec(t, d, query+expr+" DESC,id")
	if !reflect.DeepEqual(alias.Rows, direct.Rows) {
		t.Fatalf("direct sort differs: %v, %v", direct.Rows, alias.Rows)
	}
	p := objectExec(t, d, "EXPLAIN ANALYZE SELECT id FROM docs ORDER BY "+expr+" DESC,id")
	var analyzed int64
	for _, op := range p.Profile.Operators {
		if op.Operator == "FulltextDocumentAnalyzer" {
			analyzed += op.Invocations
		}
	}
	if analyzed != 4 {
		t.Fatalf("direct sort analyzed %d documents, want 4", analyzed)
	}
}

func TestFulltextJudgedRanking(t *testing.T) {
	data, err := os.ReadFile("testdata/fulltext_relevance.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Documents []struct {
			ID          int64
			Title, Body string
			Repeat      int
		}
		Queries []struct {
			Term   string
			Exact  int64
			Grades map[string]int
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	d, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	quote := func(text string) string { return "'" + strings.ReplaceAll(text, "'", "''") + "'" }
	var rows []string
	for _, doc := range fixture.Documents {
		rows = append(rows, fmt.Sprintf("(%d,%s,%s)", doc.ID, quote(doc.Title), quote(strings.Repeat(doc.Body, max(1, doc.Repeat)))))
	}
	models := []struct{ table, options string }{
		{"compat", "ranking='tf_idf'"},
		{"field_default", "ranking='bm25f'"},
		{"field_weighted", "ranking='bm25f',field_weights='[5,1]',bm25_b=0.25"},
	}
	for _, m := range models {
		objectExec(t, d, "CREATE TABLE "+m.table+"(id INTEGER PRIMARY KEY,title TEXT,body TEXT);"+
			"CREATE FULLTEXT INDEX "+m.table+"_ft ON "+m.table+"(title,body) WITH (min_token_length=1,"+m.options+");"+
			"INSERT INTO "+m.table+" VALUES "+strings.Join(rows, ","))
	}
	dcg := func(grades []int) float64 {
		total := 0.0
		for i, grade := range grades[:min(10, len(grades))] {
			total += (math.Exp2(float64(grade)) - 1) / math.Log2(float64(i+2))
		}
		return total
	}
	for _, q := range fixture.Queries {
		t.Run(q.Term, func(t *testing.T) {
			var ideal []int
			for _, grade := range q.Grades {
				ideal = append(ideal, grade)
			}
			slices.Sort(ideal)
			slices.Reverse(ideal)
			var reference []int64
			for _, m := range models {
				match := "MATCH(title,body) AGAINST(" + quote(q.Term) + ")"
				result := objectExec(t, d, "SELECT id FROM "+m.table+" WHERE "+match+" ORDER BY "+match+" DESC,id")
				var ids []int64
				var grades []int
				exact := 0
				for i, row := range result.Rows {
					id := row["id"].Int
					ids = append(ids, id)
					grades = append(grades, q.Grades[strconv.FormatInt(id, 10)])
					if id == q.Exact {
						exact = i + 1
					}
				}
				t.Logf("%s nDCG@10=%.3f exact-title rank=%d", m.table, dcg(grades)/dcg(ideal), exact)
				slices.Sort(ids)
				if m.table == "compat" {
					reference = ids
				} else {
					if !slices.Equal(ids, reference) {
						t.Fatalf("%s changed natural-language OR membership", m.table)
					}
					if q.Exact != 0 && strings.Contains(q.Term, " ") && exact != 1 {
						t.Fatalf("%s exact full title ranked %d", m.table, exact)
					}
				}
			}
		})
	}
}

func TestFulltextFieldRankingWALRecovery(t *testing.T) {
	if dir := os.Getenv("SLOPDB_TEST_FULLTEXT_RECOVERY"); dir != "" {
		d, err := Open(dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		objectExec(t, d, "CREATE TABLE docs(id INTEGER PRIMARY KEY,title TEXT,body TEXT);"+
			"CREATE FULLTEXT INDEX ft ON docs(title,body) WITH (ranking='bm25f');"+
			"INSERT INTO docs VALUES(1,'Quasar','galactic core'),(2,'Archive','quasar star');"+
			"UPDATE docs SET body='unrelated nebula' WHERE id=2")
		os.Exit(0)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestFulltextFieldRankingWALRecovery$")
	cmd.Env = append(os.Environ(), "SLOPDB_TEST_FULLTEXT_RECOVERY="+dir)
	if log, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("write recovery fixture: %v\n%s", err, log)
	}
	d, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	const match = "MATCH(title,body) AGAINST('quasar')"
	result := objectExec(t, d, "SELECT id,"+match+" AS score FROM docs WHERE "+match+" ORDER BY score DESC,id")
	if len(result.Rows) != 1 || result.Rows[0]["id"].Int != 1 || result.Rows[0]["score"].Real <= 0 {
		t.Fatalf("recovered ranked rows: %v", result.Rows)
	}
	if _, err := d.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}
