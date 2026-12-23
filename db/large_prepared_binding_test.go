package db

import (
	"strings"
	"testing"
)

func TestLargePreparedBindingReusesConversionBuffer(t *testing.T) {
	d := projectionDatabase(t)
	s, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const count = 256
	query := "INSERT INTO sample VALUES " + strings.TrimSuffix(strings.Repeat("(?,?,?,?),", count/4), ",")
	stmt, err := s.Prepare(query)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	args := make([]any, count)
	for i := range args {
		args[i] = int64(i)
	}
	bind := func() {
		bound, err := stmt.bind(d, s, false, args)
		if err != nil {
			t.Fatal(err)
		}
		bound.Release()
	}
	if allocations := testing.AllocsPerRun(50, bind); allocations != 0 {
		t.Fatalf("binding %d warmed integer arguments allocated %g times", count, allocations)
	}
}

func TestWidePreparedInsertRetainsTransactionValues(t *testing.T) {
	d := projectionDatabase(t)
	objectExec(t, d, "CREATE TABLE parents(id INTEGER PRIMARY KEY, payload BLOB); CREATE TABLE children(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES parents(id), payload BLOB)")
	session, err := d.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	insert, err := session.Prepare("INSERT INTO children VALUES(?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer insert.Close()
	parent, err := session.Prepare("INSERT INTO parents VALUES(?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	value := []byte(strings.Repeat("a", 100<<10))
	isolationExec(t, session, "BEGIN")
	if _, err = session.ExecPrepared(parent, 1, value); err != nil {
		t.Fatal(err)
	}
	if _, err = session.ExecPrepared(insert, 1, 1, value); err != nil {
		t.Fatal(err)
	}
	isolationExec(t, session, "SAVEPOINT discard")
	for i := range value {
		value[i] = 'b'
	}
	if _, err = session.ExecPrepared(insert, 2, 1, value); err != nil {
		t.Fatal(err)
	}
	isolationExec(t, session, "ROLLBACK TO discard; RELEASE discard")
	if _, err = session.ExecPrepared(insert, 3, 1, value); err != nil {
		t.Fatal(err)
	}
	if _, err = session.ExecPrepared(insert, 4, 99, value); err == nil {
		t.Fatal("missing parent accepted")
	}
	isolationExec(t, session, "COMMIT")
	rows := objectExec(t, d, "SELECT id,payload FROM children ORDER BY id").Rows
	if len(rows) != 2 || rows[0]["id"].Int != 1 || rows[1]["id"].Int != 3 ||
		string(rows[0]["payload"].Blob) != strings.Repeat("a", 100<<10) || string(rows[1]["payload"].Blob) != string(value) {
		t.Fatal("prepared binding or rollback changed a retained value")
	}
}
