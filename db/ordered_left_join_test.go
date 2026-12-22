package db

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"slopdb/sql"
)

func TestOrderedLeftJoinRecentChanges(t *testing.T) {
	d := projectionDatabase(t)
	objectExec(t, d, `
		PRAGMA collation='NFC_CI';
		CREATE TABLE recentchanges(id INTEGER PRIMARY KEY, actor INTEGER, title TEXT);
		CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);
		CREATE TABLE patrol(id INTEGER PRIMARY KEY, patrolled INTEGER);
		INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob');
		INSERT INTO patrol VALUES (400, 0), (398, 0), (397, 0);
	`)
	var values []string
	for id := 1; id <= 400; id++ {
		values = append(values, fmt.Sprintf("(%d,%d,'Page %d')", id, id%3+1, id))
	}
	objectExec(t, d, "INSERT INTO recentchanges VALUES "+strings.Join(values, ",")+"; VACUUM")
	const projection = "SELECT rc.id AS id,rc.title,COALESCE(u.name,'') AS author,COALESCE(p.patrolled,1) AS patrolled"
	const joins = " LEFT JOIN users u ON u.id=rc.actor LEFT JOIN patrol p ON p.id=rc.id"
	const query = projection + " FROM recentchanges rc" + joins + " ORDER BY rc.id DESC"
	const control = "WITH newest AS (SELECT * FROM recentchanges ORDER BY id DESC LIMIT 100) " + projection +
		" FROM newest rc" + joins + " ORDER BY rc.id DESC"

	stmt, err := d.Prepare(query + " LIMIT ? OFFSET ?")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	r, err := stmt.Exec(100, 0)
	want := objectExec(t, d, control).Rows
	if err != nil || len(want) != 100 || !reflect.DeepEqual(r.Rows, want) ||
		r.Rows[0]["id"].Int != 400 || r.Rows[0]["patrolled"].Int != 0 || r.Rows[1]["patrolled"].Int != 1 ||
		r.Rows[1]["author"].Text != "Alice" || r.Rows[2]["author"].Text != "" {
		t.Fatalf("ordered prepared query differs from CTE: %v", err)
	}
	r, err = stmt.Exec(3, 2)
	if err != nil || !reflect.DeepEqual(r.Rows, want[2:5]) {
		t.Fatalf("prepared offset: %v, %v", r, err)
	}

	assertPlan := func(q, seek string, visited int64, wantHash bool) {
		t.Helper()
		p := objectExec(t, d, "EXPLAIN ANALYZE "+q)
		var foundSeek, foundHash bool
		for _, row := range p.Rows {
			switch row["opcode"].Text {
			case seek:
				foundSeek = row["p4"].Text == "PRIMARY"
			case "SorterOpen", "ActualSort":
				t.Fatalf("unexpected operator %s", row["opcode"].Text)
			case "ActualHashJoin":
				foundHash = true
			}
		}
		if !foundSeek || p.Profile == nil {
			t.Fatal("missing ordered clustered seek or query profile")
		}
		if foundHash != wantHash {
			t.Fatalf("hash join used = %v, want %v", foundHash, wantHash)
		}
		var examined int64
		for _, op := range p.Profile.Operators {
			if op.Relation == "recentchanges" && op.Operator == "RangeScan" {
				examined += op.RowsExamined
			}
		}
		if examined != visited {
			t.Fatalf("clustered rows examined = %d, want %d", examined, visited)
		}
	}
	assertPlan(query+" LIMIT 100", "SeekLT", 100, false)
	assertPlan(query+" LIMIT 3 OFFSET 2", "SeekLT", 5, false)
	assertPlan(query+" LIMIT 0 OFFSET 5", "SeekLT", 0, false)
	ascending := strings.Replace(query, "DESC", "ASC", 1)
	assertPlan(ascending+" LIMIT 3", "SeekGE", 3, false)

	for _, order := range []struct{ query, seek string }{{query, "SeekLT"}, {ascending, "SeekGE"}} {
		assertPlan(order.query, order.seek, 400, true)
		full := objectExec(t, d, order.query).Rows
		sorted := objectExec(t, d, strings.Replace(order.query, "ORDER BY rc.id", "ORDER BY (rc.id + 0)", 1)).Rows
		if len(full) != 400 || !reflect.DeepEqual(full, sorted) {
			t.Fatalf("unlimited ordered join differs from sorted control for %s", order.seek)
		}
	}
	point := strings.Replace(query, " ORDER BY", " WHERE rc.id=400 ORDER BY", 1)
	assertPlan(point, "PointLookup", 0, false)
	if got := objectExec(t, d, point).Rows; !reflect.DeepEqual(got, want[:1]) {
		t.Fatalf("unlimited ordered point lookup: %v", got)
	}

	filtered := projection + " FROM recentchanges rc" + joins + " WHERE p.patrolled=0 ORDER BY rc.id DESC LIMIT 1 OFFSET 1"
	assertPlan(filtered, "SeekLT", 3, false)
	if got := objectExec(t, d, filtered).Rows; len(got) != 1 || got[0]["id"].Int != 398 {
		t.Fatalf("rejected joined rows consumed the window: %v", got)
	}
	// A transaction sees its own insert and delete through the reverse scan
	// and its own optional lookup row in the same statement.
	s, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetDialect(sql.DialectPostgreSQL)
	if got := isolationExec(t, s, query+" OFFSET 398").Rows; len(got) != 2 || got[0]["id"].Int != 2 || got[1]["id"].Int != 1 {
		t.Fatalf("unlimited ordered join offset: %v", got)
	}
	isolationExec(t, s, "BEGIN; DELETE FROM recentchanges WHERE id=400; INSERT INTO recentchanges VALUES(401,NULL,'Pending'); INSERT INTO patrol VALUES(401,0)")
	got := isolationExec(t, s, query+" LIMIT 2").Rows
	if len(got) != 2 || got[0]["id"].Int != 401 || got[0]["author"].Text != "" ||
		got[0]["patrolled"].Int != 0 || got[1]["id"].Int != 399 {
		t.Fatalf("ordered join missed transaction overlay: %v", got)
	}
	full := isolationExec(t, s, query).Rows
	if len(full) != 400 || !reflect.DeepEqual(full[:2], got) {
		t.Fatal("unlimited ordered join missed transaction overlay")
	}
	isolationExec(t, s, "ROLLBACK")
}

func TestOrderedLeftJoinRequiresUniqueProbeAndMatchingOrder(t *testing.T) {
	d := projectionDatabase(t)
	objectExec(t, d, `
		CREATE TABLE changes(a INTEGER, b INTEGER, actor INTEGER, PRIMARY KEY(a,b));
		CREATE TABLE actors(user_id INTEGER UNIQUE, name TEXT);
		CREATE TABLE many(change_id INTEGER, v INTEGER);
		CREATE INDEX many_change ON many(change_id);
		INSERT INTO changes VALUES(1,1,7),(1,2,7),(2,1,8);
		INSERT INTO actors VALUES(7,'first'),(8,'second');
		INSERT INTO many VALUES(2,10),(2,20),(1,30);
	`)
	const composite = "SELECT c.a AS a,c.b AS b,u.name FROM changes c LEFT JOIN actors u ON u.user_id=c.actor"
	for _, tc := range []struct {
		order string
		sort  bool
		a, b  int64
	}{
		{"c.a DESC,c.b DESC", false, 2, 1},
		{"c.a ASC,c.b DESC", true, 1, 2},
		{"u.name DESC,c.b DESC", true, 2, 1},
	} {
		query := composite + " ORDER BY " + tc.order + " LIMIT 1"
		plan := objectExec(t, d, "EXPLAIN "+query)
		sort := false
		for _, row := range plan.Rows {
			sort = sort || row["opcode"].Text == "SorterOpen"
		}
		r := objectExec(t, d, query)
		if sort != tc.sort || len(r.Rows) != 1 || r.Rows[0]["a"].Int != tc.a || r.Rows[0]["b"].Int != tc.b {
			t.Fatalf("order %s: sort=%v, got %v", tc.order, sort, r.Rows)
		}
	}
	const fanoutQuery = "SELECT c.a AS a,m.v AS v FROM changes c LEFT JOIN many m ON m.change_id=c.a ORDER BY c.a DESC LIMIT 2"
	fanoutPlan := objectExec(t, d, "EXPLAIN "+fanoutQuery)
	sort := false
	for _, row := range fanoutPlan.Rows {
		sort = sort || row["opcode"].Text == "SorterOpen"
	}
	fanout := objectExec(t, d, fanoutQuery)
	if !sort || len(fanout.Rows) != 2 || fanout.Rows[0]["v"].Int+fanout.Rows[1]["v"].Int != 30 ||
		fanout.Rows[0]["a"].Int != 2 || fanout.Rows[1]["a"].Int != 2 {
		t.Fatalf("fan-out join changed the limit: %v", fanout.Rows)
	}
}
