package replication

import (
	"bytes"
	"net"
	"testing"
	"time"
)

type shortFrameWriter struct{ bytes.Buffer }

func (w *shortFrameWriter) Write(p []byte) (int, error) {
	if len(p) > 3 {
		p = p[:3]
	}
	return w.Buffer.Write(p)
}

func TestSnapshotFramesHandlePartialWrites(t *testing.T) {
	var writer shortFrameWriter
	if err := writeFrame(&writer, []byte("key"), []byte("complete value")); err != nil {
		t.Fatal(err)
	}
	k, v, err := readFrame(bytes.NewReader(writer.Bytes()))
	if err != nil || string(k) != "key" || string(v) != "complete value" {
		t.Fatal(string(k), string(v), err)
	}
}

type shortAuthConn struct{ net.Conn }

func (c shortAuthConn) Write(p []byte) (int, error) {
	if len(p) > 3 {
		p = p[:3]
	}
	return c.Conn.Write(p)
}

func TestReplicationAuthenticationHandlesPartialWrites(t *testing.T) {
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	_ = a.SetDeadline(time.Now().Add(2 * time.Second))
	_ = b.SetDeadline(time.Now().Add(2 * time.Second))
	done := make(chan error, 1)
	go func() { done <- authenticate(shortAuthConn{a}, "secret-token", "cluster", true) }()
	if err := authenticate(shortAuthConn{b}, "secret-token", "cluster", false); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestUnixEndpointsRejectCredentials(t *testing.T) {
	if _, err := parseEndpoint("unix://ignored@/tmp/socket"); err == nil {
		t.Fatal("Unix endpoint silently discarded credentials")
	}
}
