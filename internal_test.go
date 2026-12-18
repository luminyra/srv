package srv_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/luminyra/srv"
)

// The internal server answers while the components after it start, and says
// that the app is not ready until they have.
func TestInternalServer(t *testing.T) {
	app, err := srv.New(srv.Config{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	server := app.InternalServer("127.0.0.1:0", map[string]http.Handler{
		"GET /metrics": http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "metrics") }),
	})
	get := func(path string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+server.Addr().String()+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(body)
	}

	starting, started, up := make(chan struct{}), make(chan struct{}), make(chan struct{})
	app.Add(
		srv.Serve("internal", server),
		srv.Hook("migrations", func(context.Context) error {
			close(starting)
			<-started
			return nil
		}, nil),
		srv.Hook("up", func(context.Context) error { close(up); return nil }, nil),
	)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()

	<-starting
	if status, _ := get("/livez"); status != http.StatusOK {
		t.Errorf("/livez while starting: %d", status)
	}
	if status, _ := get("/readyz"); status != http.StatusServiceUnavailable {
		t.Errorf("/readyz while starting: %d", status)
	}
	close(started)
	<-up
	for !app.Ready() {
		select {
		case err := <-done:
			t.Fatalf("the app ended: %v", err)
		default:
		}
	}
	if status, body := get("/readyz"); status != http.StatusOK {
		t.Errorf("/readyz: %d %s", status, body)
	}
	if status, body := get("/metrics"); status != http.StatusOK || body != "metrics" {
		t.Errorf("/metrics: %d %s", status, body)
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
