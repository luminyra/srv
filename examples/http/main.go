package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/luminyra/srv"
)

func main() {
	ctx, stop := srv.SignalContext(context.Background())
	defer stop()

	app := srv.New(srv.Config{})
	mux := http.NewServeMux()
	mux.Handle("GET /readyz", app.ReadyHandler())
	mux.Handle("GET /livez", srv.LiveHandler())
	mux.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("hello\n"))
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	app.Add(srv.Serve("http", srv.HTTP("127.0.0.1:8080", server)))
	err := app.Run(ctx)
	if ctx.Err() != nil {
		// The cause names the signal that started shutdown.
		slog.Info("service stopped", "cause", context.Cause(ctx))
	}
	if err != nil {
		slog.Error("service failed", "err", err)
		os.Exit(1)
	}
}
