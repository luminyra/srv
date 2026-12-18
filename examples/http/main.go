// Command http serves in-memory orders and health probes until a shutdown signal arrives.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/luminyra/srv"
)

func main() {
	ctx, stop := srv.SignalContext(context.Background())
	defer stop()

	app, err := srv.New(srv.Config{})
	if err != nil {
		slog.Error("invalid configuration", "err", err)
		os.Exit(1)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /readyz", app.ReadyHandler())
	mux.Handle("GET /livez", srv.LiveHandler())
	type order struct {
		ID       string `json:"id"`
		SKU      string `json:"sku"`
		Customer string `json:"customer"`
		Quantity int    `json:"quantity"`
		Status   string `json:"status"`
	}
	orders := map[string]order{
		"1": {ID: "1", SKU: "SKU-TEA", Customer: "alice", Quantity: 2, Status: "PAID"},
		"2": {ID: "2", SKU: "SKU-MUG", Customer: "bob", Quantity: 1, Status: "SHIPPED"},
	}
	mux.HandleFunc("GET /v1/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		o, ok := orders[r.PathValue("id")]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "order not found"})
			return
		}
		_ = json.NewEncoder(w).Encode(o)
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	app.Add(srv.Serve("http", srv.HTTP("127.0.0.1:8080", server)))
	err = app.Run(ctx)
	if ctx.Err() != nil {
		// The cause names the signal that started shutdown.
		slog.Info("service stopped", "cause", context.Cause(ctx))
	}
	if err != nil {
		slog.Error("service failed", "err", err)
		os.Exit(1)
	}
}
