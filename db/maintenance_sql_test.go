package db

import (
	"fmt"
	"testing"
)

func TestMaintenanceSQLCompatibility(t *testing.T) {
	d := projectionDatabase(t)
	objectExec(t, d, `CREATE TABLE parent(id INTEGER PRIMARY KEY);
		CREATE TABLE "text"(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE);
		CREATE TRIGGER noop AFTER DELETE ON "text" BEGIN SELECT 1; END;
		INSERT INTO parent VALUES(1);
		INSERT INTO "text" VALUES(1,1),(2,1);
		DROP TRIGGER IF EXISTS noop; DROP TRIGGER IF EXISTS noop;
		DELETE FROM text WHERE id=2;`)
	s, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	check := func(want int64) {
		t.Helper()
		got := isolationExec(t, s, "PRAGMA foreign_keys")
		if len(got.Rows) != 1 || got.Rows[0]["foreign_keys"].Int != want {
			t.Fatalf("foreign_keys = %v, want %d", got.Rows, want)
		}
	}
	check(1)
	isolationExec(t, s, "BEGIN; PRAGMA foreign_keys=OFF")
	check(1)
	isolationExec(t, s, "ROLLBACK; PRAGMA foreign_keys=OFF")
	check(0)
	isolationExec(t, s, "DELETE FROM parent WHERE id=1")
	if len(objectExec(t, d, `SELECT id FROM "text"`).Rows) != 1 {
		t.Fatal("disabled foreign key still cascaded")
	}
	if _, err := d.Exec(`INSERT INTO "text" VALUES(3,999)`); err == nil {
		t.Fatal("foreign_keys leaked to another session")
	}
	isolationExec(t, s, "PRAGMA foreign_keys(ON)")
	check(1)
	if _, err := s.Exec(`UPDATE "text" SET parent_id=999 WHERE id=1`); err == nil {
		t.Fatal("re-enabled foreign key did not enforce update")
	}
}

func BenchmarkIndexedChildWritesInTransaction(b *testing.B) {
	for _, size := range []int{1000, 5000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			d, err := Open(b.TempDir(), nil)
			if err != nil {
				b.Fatal(err)
			}
			defer d.Close()
			exec := func(q string) {
				b.Helper()
				if _, err := d.Exec(q); err != nil {
					b.Fatal(err)
				}
			}
			exec("CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY,p INTEGER REFERENCES parent(id), lookup INTEGER UNIQUE, v INTEGER); INSERT INTO parent VALUES(1)")
			exec(fmt.Sprintf("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<%d) INSERT INTO child SELECT i,1,i,0 FROM n", size))
			update, err := d.Prepare("UPDATE child SET v=v+1 WHERE lookup=?")
			if err != nil {
				b.Fatal(err)
			}
			defer update.Close()
			remove, err := d.Prepare("DELETE FROM child WHERE lookup=?")
			if err != nil {
				b.Fatal(err)
			}
			defer remove.Close()
			for b.Loop() {
				exec("BEGIN")
				for i := 1; i <= size; i++ {
					stmt := update
					if i%2 == 0 {
						stmt = remove
					}
					if result, err := stmt.Exec(i); err != nil || result.Changes != 1 {
						b.Fatalf("statement %d failed: %v, %v", i, result, err)
					}
				}
				b.StopTimer()
				exec("ROLLBACK")
				b.StartTimer()
			}
		})
	}
}
