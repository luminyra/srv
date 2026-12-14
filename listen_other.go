//go:build !unix

package srv

import (
	"errors"
	"fmt"
	"runtime"
)

func setReuse(uintptr, bool, bool) error {
	return fmt.Errorf("srv: SO_REUSEADDR and SO_REUSEPORT on %s: %w", runtime.GOOS, errors.ErrUnsupported)
}
