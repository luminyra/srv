package srv

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHTTPEndpoint(t *testing.T) {
	for _, mode := range []string{"http", "https"} {
		t.Run(mode, func(t *testing.T) {
			server := &http.Server{
				Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					_, _ = w.Write([]byte("served"))
				}),
			}
			client := &http.Client{Timeout: 3 * time.Second}
			if mode == "https" {
				fixture := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
				defer fixture.Close()
				server.TLSConfig = fixture.TLS.Clone()
				client = fixture.Client()
				client.Timeout = 3 * time.Second
			}
			endpoint := HTTP("127.0.0.1:0", server)
			if endpoint.Addr() != nil {
				t.Fatalf("Addr before Start = %v, want nil", endpoint.Addr())
			}
			if err := endpoint.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			defer endpoint.Close()
			resp, err := client.Get(mode + "://" + endpoint.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != http.StatusOK || string(body) != "served" {
				t.Fatalf("status=%d body=%q read error=%v", resp.StatusCode, body, err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := endpoint.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if err := endpoint.Wait(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHTTPStartupFailuresAndClose(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	busy := HTTP(occupied.Addr().String(), &http.Server{})
	if err := busy.Start(t.Context()); err == nil {
		t.Fatal("Start succeeded on an occupied address")
	}

	invalidTLS := HTTP("127.0.0.1:0", &http.Server{TLSConfig: &tls.Config{}})
	if err := invalidTLS.Start(t.Context()); err == nil {
		t.Fatal("Start succeeded without a TLS certificate source")
	}

	endpoint := HTTP("127.0.0.1:0", &http.Server{})
	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := endpoint.Close(); err != nil {
		t.Fatal(err)
	}
	if err := endpoint.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPAddressFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		addr   string
		server *http.Server
		want   string
	}{
		{"explicit", "127.0.0.1:1", &http.Server{Addr: "127.0.0.1:2"}, "127.0.0.1:1"},
		{"server", "", &http.Server{Addr: "127.0.0.1:2"}, "127.0.0.1:2"},
		{"http", "", &http.Server{}, ":http"},
		{"https", "", &http.Server{TLSConfig: &tls.Config{}}, ":https"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := HTTP(tc.addr, tc.server).addr; got != tc.want {
				t.Fatalf("addr = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestHTTPNilServerPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("HTTP(addr, nil) did not panic")
		}
	}()
	HTTP(":0", nil)
}
