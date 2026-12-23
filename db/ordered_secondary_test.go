package db

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"slopdb/sql"
)

func assertOrderedAccess(t *testing.T, db *Database, query, opcode, index string, reads int64) {
	t.Helper()
	result := objectExec(t, db, "EXPLAIN ANALYZE "+query)
	var seek bool
	for _, row := range result.Rows {
		switch row["opcode"].Text {
		case opcode:
			seek = seek || row["p4"].Text == index || strings.HasPrefix(row["p4"].Text, index+":")
		case "SorterOpen", "ActualSort":
			t.Fatalf("%s: unexpected sort", query)
		}
	}
	if !seek || result.Profile == nil {
		t.Fatalf("%s: missing %s on %s or execution profile", query, opcode, index)
	}
	var examined int64
	for _, op := range result.Profile.Operators {
		if op.Operator == "RangeScan" {
			examined += op.RowsExamined + op.IndexEntriesExamined
		}
	}
	if examined != reads {
		t.Fatalf("%s: examined %d index or table rows, want %d", query, examined, reads)
	}
}

func TestOrderedSecondaryBrowse(t *testing.T) {
	db := projectionDatabase(t)
	objectExec(t, db, `
		CREATE TABLE articles(id INTEGER PRIMARY KEY, namespace INTEGER, title TEXT, category TEXT, score REAL);
		INSERT INTO articles VALUES
			(1,0,'History','Science',-2.0),
			(2,0,'History!','Science',0.0),
			(3,0,'History:','Science!',-0.0),
			(4,0,'history_early','Science:',0.5),
			(5,0,'History_main','science_tools',0.75),
			(6,1,'History','Science',0.45),
			(7,0,NULL,NULL,NULL);
	`)
	insert, err := db.Prepare("INSERT INTO articles VALUES(?,0,?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer insert.Close()
	objectExec(t, db, "BEGIN")
	for id := 8; id < 3008; id++ {
		if _, err = insert.Exec(id, fmt.Sprintf("Other%04d", id), "Unrelated", 0.9); err != nil {
			t.Fatal(err)
		}
	}
	objectExec(t, db, `
		COMMIT;
		CREATE UNIQUE INDEX by_title ON articles(namespace,title);
		CREATE INDEX by_category ON articles(category);
		CREATE INDEX by_score ON articles(namespace,score);
		ANALYZE articles;
	`)

	assertOrderedAccess(t, db, "SELECT id FROM articles WHERE namespace=0 ORDER BY title LIMIT 50", "SeekGE", "by_title", 50)
	browse := "SELECT id FROM articles WHERE namespace=0 ORDER BY title LIMIT 4 OFFSET 1"
	assertOrderedAccess(t, db, browse, "SeekGE", "by_title", 5)
	assertProjection(t, objectExec(t, db, browse), []string{"id"}, [][]int64{{1}, {2}, {3}, {5}})

	prefix := "SELECT id FROM articles WHERE namespace=0 AND title LIKE 'History%'"
	assertOrderedAccess(t, db, prefix, "SeekGE", "by_title", 5)
	prefix += " ORDER BY title DESC LIMIT 2"
	assertOrderedAccess(t, db, prefix, "SeekLT", "by_title", 2)
	assertProjection(t, objectExec(t, db, prefix), []string{"id"}, [][]int64{{4}, {5}})
	escaped := "SELECT id FROM articles WHERE namespace=0 AND title LIKE 'History!_%' ESCAPE '!' ORDER BY title"
	assertProjection(t, objectExec(t, db, escaped), []string{"id"}, [][]int64{{5}, {4}})

	distinct := "SELECT DISTINCT category FROM articles WHERE category LIKE 'Science%' ORDER BY category LIMIT 2 OFFSET 1"
	assertOrderedAccess(t, db, distinct, "SeekGE", "by_category", 5)
	got := objectExec(t, db, distinct)
	if len(got.Rows) != 2 || got.Rows[0]["category"].Text != "Science!" || got.Rows[1]["category"].Text != "Science:" {
		t.Fatal(got.Rows)
	}
	assertOrderedAccess(t, db, "SELECT DISTINCT category FROM articles ORDER BY category LIMIT 3", "SeekGE", "by_category", 5)

	random := "SELECT id FROM articles WHERE namespace=0 AND score>=0.4 ORDER BY score LIMIT 1"
	assertOrderedAccess(t, db, random, "SeekGE", "by_score", 1)
	assertProjection(t, objectExec(t, db, random), []string{"id"}, [][]int64{{4}})

	point, err := db.Prepare(strings.Replace(random, "0.4", "?", 1))
	if err != nil {
		t.Fatal(err)
	}
	defer point.Close()
	result, err := point.Exec(0.7)
	if err != nil {
		t.Fatal(err)
	}
	assertProjection(t, result, []string{"id"}, [][]int64{{5}})

	session, err := db.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	session.SetDialect(sql.DialectPostgreSQL)
	strict := isolationExec(t, session, "SELECT id FROM articles WHERE namespace=0 AND title LIKE 'History%' ORDER BY title").Rows
	if len(strict) != 4 || strict[3]["id"].Int != 5 {
		t.Fatalf("case-sensitive LIKE returned %v", strict)
	}
	if _, err := db.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedIndexedJoinDrivingWindow(t *testing.T) {
	db := projectionDatabase(t)
	objectExec(t, db, `
		CREATE TABLE changes(id INTEGER PRIMARY KEY, namespace INTEGER, title TEXT, actor INTEGER);
		CREATE TABLE actors(id INTEGER PRIMARY KEY, name TEXT);
		CREATE INDEX changes_title ON changes(namespace,title);
		INSERT INTO actors VALUES (1,'Ada'),(2,'Linus');
		INSERT INTO changes VALUES
			(1,0,'a',1),(2,0,'a!',2),(3,0,'a:',NULL),(4,0,'ab',1),(5,1,'az',2),(6,0,'z',NULL);
	`)
	left := "SELECT c.*, COALESCE(a.name,'') AS author FROM changes c LEFT JOIN actors a ON a.id=c.actor WHERE c.namespace=0 ORDER BY c.title DESC LIMIT 2 OFFSET 1"
	assertOrderedAccess(t, db, left, "SeekLT", "changes_title", 3)
	rows := objectExec(t, db, left).Rows
	if len(rows) != 2 || rows[0]["id"].Int != 4 || rows[0]["author"].Text != "Ada" || rows[1]["id"].Int != 3 || rows[1]["author"].Text != "" {
		t.Fatal(rows)
	}

	inner := "SELECT c.id,a.name FROM changes c INNER JOIN actors a ON a.id=c.actor WHERE c.namespace=0 AND a.name<>'Linus' ORDER BY c.title DESC LIMIT 1 OFFSET 1"
	assertOrderedAccess(t, db, inner, "SeekLT", "changes_title", 5)
	optimized := objectExec(t, db, inner).Rows
	reference := objectExec(t, db, strings.Replace(inner, "c.title DESC", "(c.title || '') DESC", 1)).Rows
	if len(optimized) != 1 || !reflect.DeepEqual(optimized, reference) {
		t.Fatalf("ordered join %v, sorted control %v", optimized, reference)
	}
}
