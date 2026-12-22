package wire

import (
	"errors"
	"net"
	"os"
	"sync"
	"syscall"
	"time"
)

var unixListenMu sync.Mutex

func listenUnixPrivate(address string) (net.Listener, error) {
	unixListenMu.Lock()
	oldMask := syscall.Umask(0177)
	listener, err := net.Listen("unix", address)
	syscall.Umask(oldMask)
	unixListenMu.Unlock()
	return listener, err
}

// Listen reclaims a Unix socket left by an unclean process exit. It preserves
// live listeners, regular files and symlinks. TCP uses net.Listen unchanged.
// Unix sockets are created atomically with 0600 permissions to avoid a TOCTOU
// window between bind and chmod.
func Listen(network, address string) (net.Listener, error) {
	if network != "unix" {
		return net.Listen(network, address)
	}
	listener, err := listenUnixPrivate(address)
	if err == nil {
		return listener, nil
	}
	info, statErr := os.Lstat(address)
	if statErr != nil || info.Mode()&os.ModeSocket == 0 {
		return nil, err
	}
	connection, dialErr := net.DialTimeout("unix", address, 200*time.Millisecond)
	if dialErr == nil {
		connection.Close()
		return nil, err
	}
	if !errors.Is(dialErr, syscall.ECONNREFUSED) {
		return nil, err
	}
	current, statErr := os.Lstat(address)
	if statErr != nil || !os.SameFile(info, current) {
		return nil, err
	}
	if removeErr := os.Remove(address); removeErr != nil {
		return nil, removeErr
	}
	return listenUnixPrivate(address)
}
