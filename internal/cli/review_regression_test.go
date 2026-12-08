package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"slopdb/db"
	sqldb "slopdb/sql"
)

func TestSplitSQLKeepsTriggerBodyAndRecoversDepth(t *testing.T) {
	trigger := "CREATE TRIGGER trg AFTER INSERT ON t BEGIN INSERT INTO log VALUES (CASE WHEN NEW.id > 0 THEN 1 ELSE 0 END); END;"
	for _, comment := range []string{"-- lead\n", "/* lead */ "} {
		want := []string{comment + trigger, "SELECT 2;"}
		if got := splitSQL(strings.Join(want, "\n")); !slices.Equal(got, want) {
			t.Fatalf("split trigger: got %#v, want %#v", got, want)
		}
	}
	want := []string{"SELECT 1);", "SELECT (2);", "SELECT 3;"}
	if got := splitSQL(strings.Join(want, "\n")); !slices.Equal(got, want) {
		t.Fatalf("split after unmatched parenthesis: got %#v, want %#v", got, want)
	}
}

func TestReviewHasStatementTerminatorTriggerBlock(t *testing.T) {
	partial := "CREATE TRIGGER trg AFTER INSERT ON t BEGIN INSERT INTO log VALUES (NEW.id);"
	if hasStatementTerminator(partial, sqldb.ParseOptions{}) {
		t.Fatalf("expected partial trigger body semicolon NOT to terminate statement")
	}
	complete := partial + " END;"
	if !hasStatementTerminator(complete, sqldb.ParseOptions{}) {
		t.Fatalf("expected completed trigger with END; to terminate statement")
	}
	nestedCase := "CREATE TRIGGER trg AFTER INSERT ON t BEGIN INSERT INTO log VALUES (CASE WHEN NEW.id > 0 THEN 1 ELSE 0 END); END;"
	if !hasStatementTerminator(nestedCase, sqldb.ParseOptions{}) {
		t.Fatalf("expected trigger containing CASE ... END to terminate at final END;")
	}
}

func TestReviewHandleOpenPreservesDBOnFailureAndCleansTempDir(t *testing.T) {
	origDB, origPath, origTemp, origOpts := currentDB, currentDBPath, currentTempDir, currentDBOptions
	defer func() {
		_ = closeCurrentDatabase()
		currentDB, currentDBPath, currentTempDir, currentDBOptions = origDB, origPath, origTemp, origOpts
	}()

	root := t.TempDir()
	dbDir := filepath.Join(root, "first")
	d, err := db.Open(dbDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	currentDB = d
	currentDBPath = dbDir
	currentTempDir = ""
	currentDBOptions = nil

	// Passing a regular file as a DB directory path causes db.Open to fail.
	badPath := filepath.Join(root, "not-a-dir")
	if err := os.WriteFile(badPath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	handleOpen(".open " + badPath)
	if currentDB != d || currentDBPath != dbDir {
		t.Fatalf("failed .open must leave previous database open and intact")
	}
	if _, err := currentDB.Exec("CREATE TABLE keep (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("previous database unusable after failed .open: %v", err)
	}

	// .open without path creates a temp dir that must be removed on close.
	handleOpen(".open")
	tmpPath := currentTempDir
	if tmpPath == "" {
		t.Fatalf("expected .open without path to track currentTempDir")
	}
	if err := closeCurrentDatabase(); err != nil {
		t.Fatalf("closeCurrentDatabase: %v", err)
	}
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Fatalf("expected temp dir %q to be cleaned up, stat err=%v", tmpPath, err)
	}
}

func TestReviewOnceClosesOnErrorAndChangesFlag(t *testing.T) {
	origDB, origPath, origTemp, origOpts := currentDB, currentDBPath, currentTempDir, currentDBOptions
	origCfg := *cliCfg
	defer func() {
		closeCLIOutputFiles()
		_ = closeCurrentDatabase()
		*cliCfg = origCfg
		currentDB, currentDBPath, currentTempDir, currentDBOptions = origDB, origPath, origTemp, origOpts
	}()

	d, err := db.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	currentDB = d
	currentDBPath = ""
	currentTempDir = ""
	currentDBOptions = nil

	var buf bytes.Buffer
	cliCfg.output = &buf
	cliCfg.onceFile = nil
	cliCfg.oncePrevOutput = nil
	cliCfg.bail = false
	cliCfg.changes = true

	// .once file must close and restore output even when the SQL statement errors.
	oncePath := filepath.Join(t.TempDir(), "once.out")
	f, err := os.Create(oncePath)
	if err != nil {
		t.Fatal(err)
	}
	cliCfg.oncePrevOutput = cliCfg.output
	cliCfg.onceFile = f
	cliCfg.output = f

	executeSQL("SELECT * FROM does_not_exist", false)
	if cliCfg.onceFile != nil || cliCfg.output != &buf {
		t.Fatalf("expected .once to close and restore previous output on error")
	}

	// .changes on must print changes even for INSERT with LastID > 0.
	executeSQL("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)", false)
	buf.Reset()
	executeSQL("INSERT INTO items (v) VALUES ('a')", false)
	if !strings.Contains(buf.String(), "changes: 1") {
		t.Fatalf("expected changes: 1 in output with .changes on, got %q", buf.String())
	}
}
