package db

import (
	"context"
	"errors"
	"strings"
	"testing"

	"slopdb/sql"
)

func TestParsedQueryRejectsTypedNil(t *testing.T) {
	// Input validation must complete before accessing session state.
	s := new(Session)
	for _, statement := range []sql.Statement{(*sql.SelectStmt)(nil), (*sql.UnionStmt)(nil)} {
		func() {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("typed-nil input panicked: %v", p)
				}
			}()
			if _, err := s.QueryParsedContext(context.Background(), "nil", statement); err == nil || !strings.Contains(err.Error(), "nil parsed") {
				t.Errorf("typed nil was not rejected: %v", err)
			}
		}()
	}
}

func TestBeginContextPassesAdmissionContext(t *testing.T) {
	d := projectionDatabase(t)
	type marker struct{}
	ctx := context.WithValue(context.Background(), marker{}, "begin")
	want := errors.New("admission observed caller context")
	d.SetReplicationGuard(&ReplicationGuard{Check: func(context.Context) error { return nil }, CheckSession: func(got context.Context) error {
		if got.Value(marker{}) != "begin" {
			return errors.New("lost caller context")
		}
		return want
	}})
	t.Cleanup(func() { d.SetReplicationGuard(nil) })
	if _, err := d.BeginContext(ctx); !errors.Is(err, want) {
		t.Fatalf("transaction session admission lost its context: %v", err)
	}
}

func TestMaintenancePassesAdmissionContext(t *testing.T) {
	d := projectionDatabase(t)
	type marker struct{}
	ctx := context.WithValue(context.Background(), marker{}, "maintenance")
	want := errors.New("maintenance admission saw caller context")
	d.SetReplicationGuard(&ReplicationGuard{Check: func(context.Context) error { return nil }, CheckSession: func(got context.Context) error {
		if got.Value(marker{}) != "maintenance" {
			return errors.New("lost maintenance context")
		}
		return want
	}})
	t.Cleanup(func() { d.SetReplicationGuard(nil) })
	if err := d.BackupContext(ctx, t.TempDir()+"/backup"); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if _, err := d.CheckIntegrityContext(ctx); !errors.Is(err, want) {
		t.Fatal(err)
	}
}
