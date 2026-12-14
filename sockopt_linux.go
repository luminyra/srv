//go:build linux && !mips && !mipsle && !mips64 && !mips64le

package srv

// The syscall package omits SO_REUSEPORT on some Linux architectures.
const soReusePort = 0xf
