package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	ordersv1 "github.com/luminyra/srv/examples/service/orders/v1"
)

func TestPendingOrdersWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		store := &orderStore{logger: slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug}))}
		for _, state := range []string{"PENDING", "PAID", "PENDING"} {
			if _, err := store.create(&ordersv1.CreateOrderRequest{Sku: "tea", Customer: "alice", Quantity: 1}, state); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- store.logPending(ctx) }()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if !strings.Contains(log.String(), "count=2") {
			t.Fatalf("pending sample: %s", log.String())
		}
		store.setDown(true)
		log.Reset()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if log.Len() != 0 {
			t.Fatalf("offline sample: %s", log.String())
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

func TestCommandTLSFiles(t *testing.T) {
	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	defer fixture.Close()
	dir := t.TempDir()
	cert := fixture.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []struct {
		name, kind string
		data       []byte
	}{
		{"cert.pem", "CERTIFICATE", cert.Certificate[0]},
		{"key.pem", "PRIVATE KEY", key},
	} {
		if err := os.WriteFile(filepath.Join(dir, part.name), pem.EncodeToMemory(&pem.Block{Type: part.kind, Bytes: part.data}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var log bytes.Buffer
	if code := command(ctx, []string{"-tls-cert=" + filepath.Join(dir, "cert.pem"), "-tls-key=" + filepath.Join(dir, "key.pem")}, &log); code != 0 {
		t.Fatalf("exit %d: %s", code, log.String())
	}
}

func TestCommand(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx     context.Context
		args    []string
		code    int
		message string
	}{
		{ctx, []string{"-http=127.0.0.1:0", "-grpc=127.0.0.1:0"}, 0, "service stopped"},
		{t.Context(), []string{"-grpc=127.0.0.1:invalid"}, 1, "component"},
		{t.Context(), []string{"-tls-key=missing"}, 1, "service failed"},
		{t.Context(), []string{"-help"}, 0, "start-timeout"},
		{t.Context(), []string{"-invalid"}, 2, "flag provided"},
	} {
		var log bytes.Buffer
		if code := command(tc.ctx, tc.args, &log); code != tc.code || !strings.Contains(log.String(), tc.message) {
			t.Errorf("%q: exit %d, output %s", tc.args, code, log.String())
		}
	}
}
