package cli

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"slopdb/db"
	"slopdb/sql"
)

func TestCSVNullDisplayIsEscaped(t *testing.T) {
	old := cliCfg
	copy := *old
	cliCfg = &copy
	t.Cleanup(func() { cliCfg = old })
	cliCfg.nullStr = "N\"A,\nunknown"
	result := &db.ExecResult{Columns: []sql.ColumnDef{{Name: "value"}}, Rows: []map[string]sql.Value{{"value": sql.NewNullValue()}}}
	rows, err := csv.NewReader(strings.NewReader(formatResultCSV(result))).ReadAll()
	if err != nil || len(rows) != 2 || len(rows[1]) != 1 || rows[1][0] != cliCfg.nullStr {
		t.Fatalf("NULL display broke CSV: %#v %v", rows, err)
	}
}

func TestUnicodeResultColumnsAlign(t *testing.T) {
	r := &db.ExecResult{Columns: []sql.ColumnDef{{Name: "名"}, {Name: "n"}}, Rows: []map[string]sql.Value{
		{"名": sql.NewTextValue("é"), "n": sql.NewIntValue(1)},
		{"名": sql.NewTextValue("e\u0301"), "n": sql.NewIntValue(2)},
		{"名": sql.NewTextValue("界"), "n": sql.NewIntValue(3)},
	}}
	want := "名 | n\n---+--\né  | 1\ne\u0301  | 2\n界 | 3\n"
	for _, got := range []string{formatResultTable(r), db.FormatResult(r)} {
		if got != want {
			t.Fatalf("Unicode table alignment:\n%q\nwant %q", got, want)
		}
	}
	if got := formatResultBox(r); !strings.Contains(got, "│ é  │ 1 │\n") || !strings.Contains(got, "│ 界 │ 3 │\n") {
		t.Fatalf("Unicode box alignment: %q", got)
	}
	if got := db.FormatResult(nil); got != "" {
		t.Fatal(got)
	}
}

func TestFailedCSVImportDoesNotLeaveCreatedTable(t *testing.T) {
	directory := t.TempDir()
	database, err := db.Open(filepath.Join(directory, "db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	previous := currentDB
	currentDB = database
	t.Cleanup(func() { currentDB = previous; _ = database.Close() })
	path := filepath.Join(directory, "invalid.csv")
	if err := os.WriteFile(path, []byte("id,value\n1,one\n\"unterminated\n"), 0600); err != nil {
		t.Fatal(err)
	}
	handleImport(path, "partial_import")
	if definition := database.GetCreateTableSQL("partial_import"); definition != "" {
		t.Fatal("failed import left its new table", definition)
	}
	if err := os.WriteFile(path, []byte("id,value\n1,one\n"), 0600); err != nil {
		t.Fatal(err)
	}
	handleImport(path, "partial_import")
	result, err := database.Exec("SELECT value FROM partial_import")
	if err != nil || len(result.Rows) != 1 || result.Rows[0]["value"].Text != "one" {
		t.Fatal(result, err)
	}
	if _, err := database.Exec("CREATE SCHEMA tenant; USE tenant"); err != nil {
		t.Fatal(err)
	}
	handleImport(path, "tenant_import")
	result, err = database.Exec("SELECT value FROM tenant.tenant_import")
	if err != nil || len(result.Rows) != 1 || result.Rows[0]["value"].Text != "one" {
		t.Fatal("import lost current namespace", result, err)
	}
}
