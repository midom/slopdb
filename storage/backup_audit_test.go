package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"slopdb/internal/filelock"
)

func TestBackupRecoversAbandonedDestinationReservation(t *testing.T) {
	dir := t.TempDir()
	source, err := NewLSMTree(filepath.Join(dir, "source"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	if err := source.Put([]byte("saved"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "backup")
	if err := os.WriteFile(target+".slopdb-backup-lock", []byte("abandoned"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := source.Backup(context.Background(), target); err != nil {
		t.Fatal(err)
	}
	restored, err := NewLSMTree(target, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restored.Close() })
	value, found, err := restored.Get([]byte("saved"))
	if err != nil || !found || string(value) != "value" {
		t.Fatal(string(value), found, err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBackupRespectsActiveDestinationReservation(t *testing.T) {
	dir := t.TempDir()
	source, err := NewLSMTree(filepath.Join(dir, "source"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	target := filepath.Join(dir, "backup")
	reservation, err := os.OpenFile(target+".slopdb-backup-lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reservation.Close() })
	if err := filelock.TryExclusive(reservation); err != nil {
		t.Fatal(err)
	}
	if err := source.Backup(context.Background(), target); err == nil {
		t.Fatal("backup ignored an active destination reservation")
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatal("failed reservation published a backup", err)
	}
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	if err := source.Backup(context.Background(), target); err != nil {
		t.Fatal("released destination cannot be reused", err)
	}
}

func TestStorageIntegrityHonorsCanceledEmptyDatabase(t *testing.T) {
	tree, err := NewLSMTree(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tree.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := tree.CheckIntegrity(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestStorageIntegrityAcceptsEmptyUserKeys(t *testing.T) {
	dir := t.TempDir()
	tree, err := NewLSMTree(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tree.Close() })
	if err := tree.Put([]byte{}, []byte("empty key value")); err != nil {
		t.Fatal(err)
	}
	if err := tree.Close(); err != nil {
		t.Fatal(err)
	}
	tree, err = NewLSMTree(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	value, found, err := tree.Get([]byte{})
	if err != nil || !found || string(value) != "empty key value" {
		t.Fatal(string(value), found, err)
	}
	if _, err := tree.CheckIntegrity(context.Background()); err != nil {
		t.Fatal(err)
	}
}
