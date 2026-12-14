//go:build solaris || hurd

package srv

// soReusePort is zero where srv does not support SO_REUSEPORT.
const soReusePort = 0
