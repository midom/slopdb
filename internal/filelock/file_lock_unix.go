//go:build unix && !aix

package filelock

import (
	"os"

	"golang.org/x/sys/unix"
)

// TryExclusive takes a nonblocking exclusive file lock released by file.Close.
func TryExclusive(file *os.File) error {
	return unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
}
