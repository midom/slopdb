package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"slopdb/db"
)

func TestRenderLookupsThroughDatabaseSQL(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	native, err := db.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = native.Close() })
	mustExec := func(q string) {
		t.Helper()
		if _, err := native.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	mustExec(`
		CREATE TABLE page(id INTEGER PRIMARY KEY, namespace INTEGER, title TEXT, UNIQUE(namespace,title));
		CREATE TABLE content(id INTEGER PRIMARY KEY, rev INTEGER UNIQUE, text_id INTEGER, html TEXT);
		INSERT INTO page VALUES(1,0,'Reference_Article'),(2,0,'x:y'),(3,0,'x:y:longer'),(4,10,'x:y');
	`)
	mustExec("BEGIN")
	for start := 1; start <= 1000; start += 128 {
		var values []string
		for i := start; i <= 1000 && i < start+128; i++ {
			html := ""
			if i%7 == 0 {
				html = strings.Repeat(fmt.Sprintf("article %d ", i), 400)
			}
			if i%127 == 0 {
				html = strings.Repeat(fmt.Sprintf("large source %d ", i), 16000)
			}
			values = append(values, fmt.Sprintf("(%d,%d,%d,'%s')", i, 2*i, 3*i, html))
		}
		mustExec("INSERT INTO content VALUES" + strings.Join(values, ","))
	}
	mustExec("INSERT INTO content VALUES(1001,NULL,3003,''),(1002,NULL,3006,''); COMMIT")
	for _, reopen := range []bool{false, true} {
		mode := "memory"
		if reopen {
			mode = "reopened"
			mustExec("CREATE INDEX rev_text ON content(rev,text_id); VACUUM")
			if err := native.Close(); err != nil {
				t.Fatal(err)
			}
			native, err = db.Open(dir, nil)
			if err != nil {
				t.Fatal(err)
			}
		}
		t.Run(mode, func(t *testing.T) {
			pool, err := OpenDB(native)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			pool.SetMaxOpenConns(2)
			single := func(row *stdsql.Row, want int64) {
				t.Helper()
				var got int64
				err := row.Scan(&got)
				if want == 0 && !errors.Is(err, stdsql.ErrNoRows) || want != 0 && (err != nil || got != want) {
					t.Fatalf("got %d, %v, want %d", got, err, want)
				}
			}
			const query = "SELECT text_id FROM content WHERE rev=?"
			for _, key := range []int64{-1, 1999, 3000} {
				single(pool.QueryRowContext(ctx, query, key), 0)
			}
			single(pool.QueryRowContext(ctx, query, 2000), 3000)
			stmt, err := pool.PrepareContext(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			for _, key := range []int64{2, 39, 2000, 2001, 2} {
				want := int64(0)
				if key%2 == 0 {
					want = key / 2 * 3
				}
				single(stmt.QueryRowContext(ctx, key), want)
			}
			single(stmt.QueryRowContext(ctx, nil), 0)
			single(pool.QueryRowContext(ctx, "SELECT id FROM page WHERE namespace=? AND title=?", 0, "x:y"), 2)
			single(pool.QueryRowContext(ctx, "SELECT id FROM page WHERE namespace=? AND title=?", 0, "x"), 0)

			read := func(q string, args ...any) []int64 {
				t.Helper()
				rows, err := pool.QueryContext(ctx, q, args...)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				var got []int64
				for rows.Next() {
					var v int64
					if err := rows.Scan(&v); err != nil {
						t.Fatal(err)
					}
					got = append(got, v)
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				return got
			}
			for _, count := range []int{1, 64, 256} {
				marks := strings.TrimSuffix(strings.Repeat("?,", count), ",")
				args := make([]any, count)
				for i := range args {
					args[i] = 2000 - i/2*2
					if i%5 == 4 {
						args[i] = 3
					}
				}
				tail := " AND c.text_id >= 2700 ORDER BY c.id DESC LIMIT 100 OFFSET 0"
				secondary := "SELECT c.text_id FROM content c WHERE c.rev IN (" + marks + ")" + tail
				scan := strings.Replace(secondary, "c.rev IN", "(c.rev+0) IN", 1)
				if got, want := read(secondary, args...), read(scan, args...); !reflect.DeepEqual(got, want) {
					t.Fatalf("%d binds returned different results: %v, %v", count, got, want)
				}
			}
			if got := read("SELECT c.text_id FROM content c WHERE (c.rev=? OR c.id=1) ORDER BY c.id DESC LIMIT 2", 2000); !reflect.DeepEqual(got, []int64{3000, 3}) {
				t.Fatalf("mixed OR returned %v", got)
			}
			if got := read("SELECT text_id FROM content WHERE rev IS NULL ORDER BY id"); !reflect.DeepEqual(got, []int64{3003, 3006}) {
				t.Fatalf("nullable unique key returned %v", got)
			}
			tx, err := pool.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.ExecContext(ctx, "UPDATE content SET rev=3 WHERE id=1"); err != nil {
				t.Fatal(err)
			}
			single(tx.QueryRowContext(ctx, query, 2), 0)
			single(tx.QueryRowContext(ctx, query, 3), 3)
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			rows, err := pool.QueryContext(ctx, "SELECT text_id FROM content WHERE rev IN (?,?) ORDER BY rev", 2, 2000)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			mustExec("UPDATE content SET text_id=99999 WHERE id=1000")
			var got []int64
			for rows.Next() {
				var value int64
				if err := rows.Scan(&value); err != nil {
					t.Fatal(err)
				}
				got = append(got, value)
			}
			if err := rows.Err(); err != nil || !reflect.DeepEqual(got, []int64{3, 3000}) {
				t.Fatalf("cursor changed after concurrent commit: %v, %v", got, err)
			}
			mustExec("UPDATE content SET text_id=3000 WHERE id=1000")
		})
	}
	if err := native.Close(); err != nil {
		t.Fatal(err)
	}
}
