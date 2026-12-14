//go:build aix || darwin || dragonfly || freebsd || netbsd || openbsd

package srv

import "syscall"

const soReusePort = syscall.SO_REUSEPORT
