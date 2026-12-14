package srv

import (
	"context"
	"net"
	"syscall"
	"time"
)

// Binder opens the listening socket of an endpoint. ListenConfig and
// *Upgrader implement it; pass one to HTTPServer.Bind.
type Binder interface {
	// Listen announces on the local network address, as net.Listen does.
	Listen(ctx context.Context, network, address string) (net.Listener, error)
}

// ListenConfig holds socket options for listeners. The zero value listens as
// net.Listen does. It is a Binder, and *Upgrader uses it for the sockets it
// does not inherit.
type ListenConfig struct {
	// ReusePort sets SO_REUSEPORT, so that several sockets, in one process
	// or in several, can listen on the same address and the kernel spreads
	// connections across them. It is supported on Linux, macOS and the
	// BSDs; elsewhere Listen fails with an error that wraps
	// errors.ErrUnsupported.
	ReusePort bool `yaml:"reuse_port" json:"reuse_port" env:"REUSE_PORT" usage:"set SO_REUSEPORT on listening sockets"`
	// ReuseAddr sets SO_REUSEADDR. Go already sets it on Unix TCP
	// listeners, so it matters for ListenPacket. It is supported on Unix
	// only.
	ReuseAddr bool `yaml:"reuse_addr" json:"reuse_addr" env:"REUSE_ADDR" usage:"set SO_REUSEADDR on listening sockets"`
	// KeepAlive is the keep-alive period of accepted TCP connections when
	// KeepAliveConfig is not enabled, as in net.ListenConfig: zero uses
	// the default of 15 seconds and a negative value disables keep-alive.
	KeepAlive time.Duration `yaml:"keep_alive" json:"keep_alive" env:"KEEP_ALIVE" usage:"keep-alive period of accepted TCP connections; negative to disable"`
	// KeepAliveConfig, when enabled, sets the idle time, the probe interval
	// and the probe count of accepted TCP connections, as in
	// net.ListenConfig.
	KeepAliveConfig net.KeepAliveConfig `yaml:"-" json:"-"`
	// Control, if not nil, runs after the options above are set, with the
	// arguments of net.ListenConfig.Control, for other socket options.
	Control func(network, address string, c syscall.RawConn) error `yaml:"-" json:"-"`
}

// Listen announces on the local network address with the configured options.
func (c ListenConfig) Listen(ctx context.Context, network, address string) (net.Listener, error) {
	return c.net().Listen(ctx, network, address)
}

// ListenPacket announces on the local network address with the configured
// socket options, as net.ListenPacket does. The keep-alive settings do not
// apply.
func (c ListenConfig) ListenPacket(ctx context.Context, network, address string) (net.PacketConn, error) {
	return c.net().ListenPacket(ctx, network, address)
}

func (c ListenConfig) net() *net.ListenConfig {
	lc := &net.ListenConfig{KeepAlive: c.KeepAlive, KeepAliveConfig: c.KeepAliveConfig}
	if c.ReuseAddr || c.ReusePort || c.Control != nil {
		lc.Control = c.control
	}
	return lc
}

func (c ListenConfig) control(network, address string, raw syscall.RawConn) error {
	if c.ReuseAddr || c.ReusePort {
		var err error
		if ctrlErr := raw.Control(func(fd uintptr) { err = setReuse(fd, c.ReuseAddr, c.ReusePort) }); ctrlErr != nil {
			return ctrlErr
		}
		if err != nil {
			return err
		}
	}
	if c.Control != nil {
		return c.Control(network, address, raw)
	}
	return nil
}

// customKeepAlive reports whether accepted connections need keep-alive
// settings other than the net package's default.
func (c ListenConfig) customKeepAlive() bool {
	return c.KeepAlive != 0 || c.KeepAliveConfig.Enable
}

// applyKeepAlive applies the keep-alive settings to an accepted connection of
// a listener that the net package did not create with them, such as one
// inherited from a parent process.
func (c ListenConfig) applyKeepAlive(conn net.Conn) error {
	tcp, ok := conn.(*net.TCPConn)
	switch {
	case !ok:
		return nil
	case c.KeepAliveConfig.Enable:
		return tcp.SetKeepAliveConfig(c.KeepAliveConfig)
	case c.KeepAlive < 0:
		return tcp.SetKeepAlive(false)
	default:
		if err := tcp.SetKeepAlive(true); err != nil {
			return err
		}
		return tcp.SetKeepAlivePeriod(c.KeepAlive)
	}
}
