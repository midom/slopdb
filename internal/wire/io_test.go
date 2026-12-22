package wire

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type partialWriter struct {
	bytes.Buffer
	maximum int
}

func (w *partialWriter) Write(data []byte) (int, error) {
	if len(data) > w.maximum {
		data = data[:w.maximum]
	}
	return w.Buffer.Write(data)
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestWriteAllPartialAndInvalidWriters(t *testing.T) {
	w := &partialWriter{maximum: 3}
	if err := WriteAll(w, []byte("complete protocol frame")); err != nil || w.String() != "complete protocol frame" {
		t.Fatal(w.String(), err)
	}
	for _, n := range []int{-1, 0, 100} {
		if err := WriteAll(writerFunc(func([]byte) (int, error) { return n, nil }), []byte("frame")); !errors.Is(err, io.ErrShortWrite) {
			t.Fatal(n, err)
		}
	}
	want := errors.New("disconnected")
	if err := WriteAll(writerFunc(func([]byte) (int, error) { return 1, want }), []byte("frame")); !errors.Is(err, want) {
		t.Fatal(err)
	}
}
