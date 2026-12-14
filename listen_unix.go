//go:build unix

package srv

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"syscall"
)

func setReuse(fd uintptr, addr, port bool) error {
	if addr {
		if err := syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
			return os.NewSyscallError("setsockopt", err)
		}
	}
	if port {
		if soReusePort == 0 {
			return fmt.Errorf("srv: SO_REUSEPORT on %s: %w", runtime.GOOS, errors.ErrUnsupported)
		}
		if err := syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, soReusePort, 1); err != nil {
			return os.NewSyscallError("setsockopt", err)
		}
	}
	return nil
}
