package driver_test

import (
	"context"
	stdsql "database/sql"
	"math"
	"sync"
	"testing"
	"time"

	"slopdb/db"
	"slopdb/driver"
	nativesql "slopdb/sql"
	"slopdb/storage"
)

func TestMaterializedQueryMainTableFromOtherSchema(t *testing.T) {
	opt := storage.DefaultOptions()
	opt.DisableWALSync = true
	d, err := db.Open(t.TempDir(), opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if _, err := d.Exec(`CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1), (2), (3);`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(`CREATE SCHEMA s1; CREATE TABLE s1.t (id INT PRIMARY KEY); INSERT INTO s1.t VALUES (10);`); err != nil {
		t.Fatal(err)
	}
	s, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Exec(`USE s1;`); err != nil {
		t.Fatal(err)
	}
	// Materialized Query (COUNT(*)) referencing main.t from schema s1 must read main.t (3 rows), not s1.t (1 row).
	rows, err := s.Query(`SELECT COUNT(*) FROM main.t;`)
	if err != nil {
		t.Fatalf("Query main.t from s1: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected 1 row")
	}
	var count int64
	if err := rows.Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("SELECT COUNT(*) FROM main.t returned %d, want 3 (double ResolveNamespaces read s1.t)", count)
	}
}

func TestSessionMethodsRaceWithClose(t *testing.T) {
	opt := storage.DefaultOptions()
	opt.DisableWALSync = true
	d, err := db.Open(t.TempDir(), opt)
	if err != nil {
		t.Fatal(err)
	}
	s, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			_ = s.SetDialect(nativesql.DialectMySQL)
			_ = s.Dialect()
			_ = s.SetIsolationLevel(nativesql.ReadCommitted)
			_ = s.IsolationLevel()
			_ = s.ParseOptions()
			if st, err := s.PrepareContext(context.Background(), "SELECT 1"); err == nil {
				_ = st.Close()
			}
		}
	}()
	go func() {
		defer wg.Done()
		time.Sleep(time.Millisecond)
		_ = d.Close()
	}()
	wg.Wait()
}

func TestTryPointUpdateMySQLRowCount(t *testing.T) {
	opt := storage.DefaultOptions()
	opt.DisableWALSync = true
	d, err := db.Open(t.TempDir(), opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	s, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SetDialect(nativesql.DialectMySQL); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(`CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 10);`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(`SELECT * FROM t;`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(`UPDATE t SET v = 20 WHERE id = 1;`); err != nil {
		t.Fatal(err)
	}
	res, err := s.Exec(`SELECT ROW_COUNT() AS rc;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["rc"].Int != 1 {
		t.Fatalf("ROW_COUNT() after point UPDATE = %+v, want 1", res.Rows)
	}
}

func TestDriverTxRollbackWithActiveRowsAndPointerArgs(t *testing.T) {
	opt := storage.DefaultOptions()
	opt.DisableWALSync = true
	native, err := db.Open(t.TempDir(), opt)
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()
	sqldb, err := driver.OpenDB(native)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	sqldb.SetMaxOpenConns(1)

	if _, err := sqldb.Exec(`CREATE TABLE items (id INT PRIMARY KEY, ts TEXT, big BIGINT UNSIGNED);`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	bigVal := uint64(math.MaxInt64) + 42
	if _, err := sqldb.Exec(`INSERT INTO items VALUES (1, ?, ?);`, &now, &bigVal); err != nil {
		t.Fatalf("Exec with *time.Time and *uint64 > MaxInt64 failed: %v", err)
	}

	// Open a pinned Conn, begin Tx, start Rows, and call Rollback BEFORE rows.Close().
	ctx := context.Background()
	c, err := sqldb.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	tx, err := c.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT id FROM items;`)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("tx.Rollback with active rows failed: %v", err)
	}
	_ = rows.Close()
	// Pinned Conn must still be usable and not wedged.
	var id int
	if err := c.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1;`).Scan(&id); err != nil || id != 1 {
		t.Fatalf("pinned Conn wedged after rollback: id=%d err=%v", id, err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify ResetSession keeps prepared statements working across Exec calls.
	stmt, err := sqldb.Prepare(`SELECT id FROM items WHERE id = ?;`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	if _, err := sqldb.Exec(`INSERT INTO items VALUES (2, 't', 1);`); err != nil {
		t.Fatal(err)
	}
	var got int
	if err := stmt.QueryRow(2).Scan(&got); err != nil || got != 2 {
		t.Fatalf("prepared stmt after ResetSession: got=%d err=%v", got, err)
	}
}

var _ *stdsql.DB
