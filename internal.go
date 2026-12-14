package srv

import (
	"log/slog"
	"net/http"
	"time"
)

// InternalServer returns a server, on an address of its own that clients must
// not reach, for what those who run a program ask of it: GET /livez, as
// LiveHandler answers it, GET /readyz, as ReadyHandler does, and routes, such
// as "GET /metrics". It asks for no credentials. A route that conflicts with a
// probe panics, as in http.ServeMux.
//
// Add it with Serve ahead of the components that take time to start, such as
// migrations, so that it answers while they do: live, and not yet ready.
func (a *App) InternalServer(addr string, routes map[string]http.Handler) *HTTPServer {
	mux := http.NewServeMux()
	mux.Handle("GET /livez", LiveHandler())
	mux.Handle("GET /readyz", a.ReadyHandler())
	for pattern, handler := range routes {
		mux.Handle(pattern, handler)
	}
	return HTTP(addr, &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
		ErrorLog:          slog.NewLogLogger(a.cfg.Logger.Handler(), slog.LevelWarn),
	})
}
