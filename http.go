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
	binder Binder
	done   chan struct{}
	err    error

	mu      sync.Mutex
	bound   net.Addr
	started bool
}

// HTTP returns an endpoint that listens on addr during Start and serves s.
// An empty addr falls back to s.Addr and then, as in net/http, to ":http" or
// ":https". It uses ServeTLS when s has a TLS configuration with a certificate
// source. Listen on ":0" and read Addr after Start to get a free port.
//
// ServeTLS clones s.TLSConfig at Start, so later changes to its fields have
// no effect, but its GetCertificate and GetConfigForClient callbacks run on
// every handshake. A GetCertificate that returns the current certificate,
// for instance from an atomic.Pointer that a reloader swaps, rotates the
// certificate for new connections without a restart; established
// connections keep the certificate they negotiated.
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
	return &HTTPServer{server: s, addr: addr, binder: ListenConfig{}, done: make(chan struct{})}
}

// Bind makes Start open the listener with b, such as a ListenConfig with
// socket options or an *Upgrader that hands the listener to the next
// process. It returns e and must be called before Start.
func (e *HTTPServer) Bind(b Binder) *HTTPServer {
	if b == nil {
		panic("srv: nil Binder")
	}
	e.binder = b
	return e
}

// Addr returns the address the server is listening on, or nil before Start
// has succeeded.
func (e *HTTPServer) Addr() net.Addr {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.bound
}

// Start listens on the configured address, with the Binder when one is set,
// and serves in the background. An HTTPServer serves once: Start fails
// after it has succeeded, so add the server to a single App.
func (e *HTTPServer) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	// Serve changes the server, so check started before reading it.
	if e.started {
		return errors.New("srv: HTTP server " + e.addr + " already started")
	}
	if cfg := e.server.TLSConfig; cfg != nil &&
		len(cfg.Certificates) == 0 && cfg.GetCertificate == nil && cfg.GetConfigForClient == nil {
		return errors.New("srv: HTTP TLS requires a configured certificate source")
	}
	ln, err := e.binder.Listen(ctx, "tcp", e.addr)
	if err != nil {
		return err
	}
	e.started, e.bound = true, ln.Addr()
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
