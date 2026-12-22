package cli

import (
	"context"
	"errors"
	"testing"

	"slopdb/db"
	"slopdb/mysqlserver"
)

type errorClosingServer struct {
	protocolServer
	failure error
}

func (s *errorClosingServer) Close() error { return errors.Join(s.protocolServer.Close(), s.failure) }

func TestWireServerPropagatesShutdownFailures(t *testing.T) {
	for _, address := range []string{"127.0.0.1:0", "invalid listener address"} {
		t.Run(address, func(t *testing.T) {
			database, err := db.Open(t.TempDir(), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = database.Close() })
			server, err := mysqlserver.New(database, mysqlserver.Config{})
			if err != nil {
				t.Fatal(err)
			}
			want := errors.New("endpoint flush failed")
			wrapped := &errorClosingServer{server, want}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if err := serveWireServers(ctx, []wireEndpoint{{server: wrapped, protocol: "MySQL", tcp: address}}); !errors.Is(err, want) {
				t.Fatal("server shutdown failure was discarded", err)
			}
		})
	}
}
