package filelock

import (
	"os"

	"golang.org/x/sys/windows"
)

// TryExclusive takes a nonblocking exclusive file lock released by file.Close.
func TryExclusive(file *os.File) error {
	var overlap windows.Overlapped
	return windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, ^uint32(0), ^uint32(0), &overlap)
}
