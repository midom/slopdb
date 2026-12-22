//go:build (!unix && !windows) || aix

package filelock

import (
	"errors"
	"os"
)

// TryExclusive refuses to open a database without operating-system exclusion.
func TryExclusive(*os.File) error { return errors.ErrUnsupported }
