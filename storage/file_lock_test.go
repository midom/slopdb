package storage

import (
	"bytes"
	"io"
	"path/filepath"
	"testing"
)

func TestDatabaseFileLockExcludesOtherOpeners(t *testing.T) {
	path := filepath.Join(t.TempDir(), "LOCK")
	first, err := acquireLock(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Close() })
	readOwner := func() []byte {
		t.Helper()
		if _, err := first.Seek(0, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(first)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	before := readOwner()
	second, err := acquireLock(path)
	if second != nil {
		_ = second.Close()
	}
	if err == nil {
		t.Fatal("concurrent database opener acquired the same file lock")
	}
	if !bytes.Equal(before, readOwner()) {
		t.Fatal("failed lock acquisition modified the owner record")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err = acquireLock(path)
	if err != nil {
		t.Fatal("close did not release the database lock", err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}
