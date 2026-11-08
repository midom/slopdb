package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWALRecoveryTruncationAcrossGenerations(t *testing.T) {
	for _, mode := range []string{"sync", "no-fsync", "no-wal"} {
		for _, older := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/older=%v", mode, older), func(t *testing.T) {
				dir := t.TempDir()
				originals := make(map[string][]byte)
				for generation := 1; generation <= 2; generation++ {
					path := filepath.Join(dir, fmt.Sprintf("WAL-%d.log", generation))
					writer, err := NewWalWriter(path)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = writer.Close() })
					for i := 1; i <= 2; i++ {
						seq := uint64((generation-1)*2 + i)
						key := []byte(fmt.Sprintf("key-%d", seq))
						if err := writer.AddRecord(EncodeWALRecord(kTypeValue, key, key, seq)); err != nil {
							t.Fatal(err)
						}
					}
					if err := writer.Close(); err != nil {
						t.Fatal(err)
					}
					originals[path], err = os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
				}
				truncated := filepath.Join(dir, "WAL-2.log")
				if older {
					truncated = filepath.Join(dir, "WAL-1.log")
				}
				if err := os.WriteFile(truncated, originals[truncated][:len(originals[truncated])-1], 0600); err != nil {
					t.Fatal(err)
				}
				options := DefaultOptions()
				options.DisableWALSync = mode == "no-fsync"
				options.DisableWAL = mode == "no-wal"
				if older {
					for attempt := 0; attempt < 2; attempt++ {
						lsm, err := NewLSMTree(dir, options)
						if lsm != nil {
							_ = lsm.Close()
						}
						if !errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "WAL-1.log") {
							t.Fatalf("older truncated WAL accepted: %v", err)
						}
						for path, original := range originals {
							want := original
							if path == truncated {
								want = want[:len(want)-1]
							}
							got, err := os.ReadFile(path)
							if err != nil || !bytes.Equal(got, want) {
								t.Fatalf("failed recovery changed %s: %v", path, err)
							}
						}
					}
					if err := os.WriteFile(truncated, originals[truncated], 0600); err != nil {
						t.Fatal(err)
					}
				}
				for reopen := 0; reopen < 2; reopen++ {
					lsm, err := NewLSMTree(dir, options)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = lsm.Close() })
					for seq := 1; seq <= 4; seq++ {
						key := []byte(fmt.Sprintf("key-%d", seq))
						value, found, err := lsm.Get(key)
						want := older || seq < 4
						if err != nil || found != want || found && !bytes.Equal(value, key) {
							t.Fatalf("reopen=%d key=%s value=%q found=%v want=%v: %v", reopen, key, value, found, want, err)
						}
					}
					if err := lsm.Close(); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}
