package driver

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"slopdb/db"
	"slopdb/storage"
)

func TestDirectStatementCacheOptInAndReuse(t *testing.T) {
	native, defaultPool := testPool(t)
	ctx := context.Background()
	execute(t, defaultPool, "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
	check := func(enabled bool) {
		t.Helper()
		pool, err := OpenDBWithOptions(native, ConnectorOptions{CacheDirectStatements: enabled})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		connection, err := pool.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		observe := func(query string) *statement {
			t.Helper()
			var result *statement
			if err := connection.Raw(func(raw any) error {
				c := raw.(*conn)
				if entry := c.direct[directStatementKey{options: c.session.ParseOptions(), query: query}]; entry != nil {
					result = entry.Value.(directStatement).stmt
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			return result
		}
		const query = "SELECT v FROM t WHERE id=? LIMIT ?"
		read := func(want int) {
			t.Helper()
			var got int
			if err := connection.QueryRowContext(ctx, query, 1, 1).Scan(&got); err != nil || got != want {
				t.Fatalf("value = %d, want %d: %v", got, want, err)
			}
		}
		if _, err := connection.ExecContext(ctx, "REPLACE INTO t VALUES (?,?)", 1, 10); err != nil {
			t.Fatal(err)
		}
		read(10)
		cached := observe(query)
		if (cached != nil) != enabled {
			t.Fatalf("cache entry present = %v, want %v", cached != nil, enabled)
		}
		if !enabled {
			return
		}
		before := cached.native.PlanStats()
		read(10)
		if after := cached.native.PlanStats(); after.Hits <= before.Hits {
			t.Fatalf("prepared binding was not reused: before %+v, after %+v", before, after)
		}
		if _, err := connection.ExecContext(ctx, "ALTER TABLE t ADD COLUMN extra INTEGER NOT NULL DEFAULT 7"); err != nil {
			t.Fatal(err)
		}
		read(10)
		if observe(query) != cached || cached.native.PlanStats().Builds <= before.Builds {
			t.Fatal("catalog change did not refresh the cached execution plan")
		}
		tx, err := connection.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE t SET v=? WHERE id=?", 20, 1); err != nil {
			t.Fatal(err)
		}
		var got int
		if err := tx.QueryRowContext(ctx, query, 1, 1).Scan(&got); err != nil || got != 20 {
			t.Fatal(got, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		read(10)
		large := "SELECT ? /*" + strings.Repeat("x", maxCachedStatementBytes) + "*/"
		if err := connection.QueryRowContext(ctx, large, 41).Scan(&got); err != nil || got != 41 || observe(large) != nil {
			t.Fatal(got, err, "oversized statement cache entry", observe(large))
		}
		for i := 0; i < directStatementLimit; i++ {
			text := fmt.Sprintf("SELECT ? + %d", i)
			if err := connection.QueryRowContext(ctx, text, 2).Scan(&got); err != nil || got != i+2 {
				t.Fatal(text, got, err)
			}
		}
		if observe(query) != nil || !cached.closed {
			t.Fatal("old cache entry survived LRU eviction")
		}
	}
	check(false)
	check(true)
}

func BenchmarkDirectParameterizedInsert(b *testing.B) {
	for _, cached := range []bool{false, true} {
		b.Run(fmt.Sprintf("cached=%t", cached), func(b *testing.B) {
			opts := storage.DefaultOptions()
			opts.DisableWALSync = true
			native, err := db.Open(b.TempDir(), opts)
			if err != nil {
				b.Fatal(err)
			}
			defer native.Close()
			pool, err := OpenDBWithOptions(native, ConnectorOptions{CacheDirectStatements: cached})
			if err != nil {
				b.Fatal(err)
			}
			defer pool.Close()
			pool.SetMaxOpenConns(1)
			ctx := context.Background()
			if _, err = pool.ExecContext(ctx, "CREATE TABLE t(a INTEGER PRIMARY KEY, b INTEGER)"); err != nil {
				b.Fatal(err)
			}
			const query = "INSERT INTO t(a,b) VALUES (?,?)"
			if _, err = pool.ExecContext(ctx, query, 0, 0); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for i := 1; b.Loop(); i++ {
				if _, err = pool.ExecContext(ctx, query, i, i); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
