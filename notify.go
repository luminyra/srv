package srv

import (
	"net"
	"os"
)

// notifyReady tells systemd that the service is ready, if systemd waits for
// that: for units of Type=notify it names a socket in NOTIFY_SOCKET.
func notifyReady() error {
	socket := os.Getenv("NOTIFY_SOCKET")
	if socket == "" {
		return nil
	}
	conn, err := net.Dial("unixgram", socket)
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = conn.Write([]byte("READY=1"))
	return err
}
