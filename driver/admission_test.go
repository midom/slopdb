package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"testing"

	"slopdb/db"
)

func TestConnectorPassesAdmissionContext(t *testing.T) {
	database, _ := testPool(t)
	connector, err := NewConnector(database)
	if err != nil {
		t.Fatal(err)
	}
	type admissionKey struct{}
	ctx := context.WithValue(context.Background(), admissionKey{}, "connect")
	want := errors.New("admission saw connect context")
	database.SetReplicationGuard(&db.ReplicationGuard{
		Check: func(context.Context) error { return nil },
		CheckSession: func(got context.Context) error {
			if got.Value(admissionKey{}) != "connect" {
				return errors.New("connector discarded admission context")
			}
			return want
		},
	})
	t.Cleanup(func() { database.SetReplicationGuard(nil) })
	connection, err := connector.Connect(ctx)
	if connection != nil {
		_ = connection.Close()
	}
	if !errors.Is(err, want) {
		t.Fatal(err)
	}
}

func TestResetPassesAdmissionContext(t *testing.T) {
	database, _ := testPool(t)
	connector, err := NewConnector(database)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := connector.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	connection := raw.(*conn)
	if _, err := connection.ExecContext(context.Background(), "CREATE TABLE reset_context(id INTEGER)", nil); err != nil {
		t.Fatal(err)
	}
	type admissionKey struct{}
	ctx := context.WithValue(context.Background(), admissionKey{}, "reset")
	want := errors.New("reset admission saw caller context")
	database.SetReplicationGuard(&db.ReplicationGuard{Check: func(context.Context) error { return nil }, CheckSession: func(got context.Context) error {
		if got.Value(admissionKey{}) != "reset" {
			return errors.New("reset discarded admission context")
		}
		return want
	}})
	t.Cleanup(func() { database.SetReplicationGuard(nil) })
	if err := connection.ResetSession(ctx); !errors.Is(err, want) || !errors.Is(err, sqldriver.ErrBadConn) {
		t.Fatal(err)
	}
	if connection.IsValid() {
		t.Fatal("failed reset left the driver connection reusable")
	}
}
