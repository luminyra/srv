package srv

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
)

// HTTPServer adapts an *http.Server to Endpoint. It also implements Close, so
// the app can force it closed when Shutdown times out. Create it with HTTP.
type HTTPServer struct {
	server *http.Server
	addr   string
	done   chan struct{}
	err    error

	mu    sync.Mutex
	bound net.Addr
}

// HTTP returns an endpoint that listens on addr during Start and serves s.
// An empty addr falls back to s.Addr and then, as in net/http, to ":http" or
// ":https". It uses ServeTLS when s has a TLS configuration with a certificate
// source. Listen on ":0" and read Addr after Start to get a free port.
func HTTP(addr string, s *http.Server) *HTTPServer {
	if s == nil {
		panic("srv: nil http.Server")
	}
	if addr == "" {
		addr = s.Addr
	}
	if addr == "" {
		addr = ":http"
		if s.TLSConfig != nil {
			addr = ":https"
		}
	}
	return &HTTPServer{server: s, addr: addr, done: make(chan struct{})}
}

// Addr returns the address the server is listening on, or nil before Start
// has succeeded.
func (e *HTTPServer) Addr() net.Addr {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.bound
}

// Start listens on the configured address and serves in the background.
func (e *HTTPServer) Start(ctx context.Context) error {
	if cfg := e.server.TLSConfig; cfg != nil &&
		len(cfg.Certificates) == 0 && cfg.GetCertificate == nil && cfg.GetConfigForClient == nil {
		return errors.New("srv: HTTP TLS requires a configured certificate source")
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", e.addr)
	if err != nil {
		return err
	}
	e.mu.Lock()
	e.bound = ln.Addr()
	e.mu.Unlock()
	go func() {
		defer close(e.done)
		defer ln.Close()
		var err error
		if e.server.TLSConfig != nil {
			err = e.server.ServeTLS(ln, "", "")
		} else {
			err = e.server.Serve(ln)
		}
		if !errors.Is(err, http.ErrServerClosed) {
			e.err = err
		}
	}()
	return nil
}

// Wait blocks until the server stops serving. It returns nil after Shutdown or Close.
func (e *HTTPServer) Wait() error {
	<-e.done
	return e.err
}

// Shutdown gracefully stops the server; see http.Server.Shutdown.
func (e *HTTPServer) Shutdown(ctx context.Context) error { return e.server.Shutdown(ctx) }

// Close immediately closes the server; see http.Server.Close.
func (e *HTTPServer) Close() error { return e.server.Close() }
