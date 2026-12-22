package cli

import (
	"os"
	"path/filepath"
	"testing"

	"slopdb/db"
)

func TestFailedOpenPreservesUsableCurrentDatabase(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "original")
	database, err := db.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	previous, previousPath := currentDB, currentDBPath
	currentDB, currentDBPath = database, path
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
		_ = database.Close()
		currentDB, currentDBPath = previous, previousPath
	})
	if _, err := database.Exec("CREATE TABLE kept(id INTEGER); INSERT INTO kept VALUES(7)"); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(root, "not-a-directory")
	if err := os.WriteFile(bad, []byte("occupied"), 0600); err != nil {
		t.Fatal(err)
	}
	handleOpen(".open " + bad)
	if currentDB != database || currentDBPath != path {
		t.Fatal("failed open discarded the current database")
	}
	if r, err := currentDB.Exec("SELECT id FROM kept"); err != nil || len(r.Rows) != 1 || r.Rows[0]["id"].Int != 7 {
		t.Fatal(r, err)
	}
	other := filepath.Join(root, "other")
	handleOpen(".open " + other)
	if currentDB == nil || currentDB == database || currentDBPath != other {
		t.Fatal("successful open did not switch databases")
	}
	reopened, err := db.Open(path, nil)
	if err != nil {
		t.Fatal("successful switch did not close old database", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if r, err := reopened.Exec("SELECT id FROM kept"); err != nil || len(r.Rows) != 1 || r.Rows[0]["id"].Int != 7 {
		t.Fatal(r, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}
