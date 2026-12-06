//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/luminyra/srv"
	journalv1 "github.com/luminyra/srv/examples/service/journal/v1"
	"github.com/luminyra/trans"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
)

type runningService struct {
	*service
	base   string
	client *http.Client
	done   chan struct{}
	err    error
}

func testConfig() config {
	return config{
		httpAddr: "127.0.0.1:0",
		grpcAddr: "127.0.0.1:0",
		lifecycle: srv.Config{
			DrainDelay:      25 * time.Millisecond,
			ShutdownTimeout: 2 * time.Second,
			StageReserve:    50 * time.Millisecond,
			CheckTimeout:    time.Second,
			CheckInterval:   10 * time.Millisecond,
		},
	}
}

// launch starts the service; extra components join the app before Run, as
// fault injection for the lifecycle tests.
func launch(t *testing.T, cfg config, client *http.Client, extra ...srv.Component) *runningService {
	t.Helper()
	d, err := newService(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	d.app.Add(extra...)
	r := &runningService{service: d, client: client, done: make(chan struct{})}
	if r.client == nil {
		r.client = &http.Client{Timeout: 3 * time.Second}
	}
	go func() {
		defer close(r.done)
		r.err = d.app.Run(t.Context())
	}()
	t.Cleanup(func() {
		d.app.Stop()
		_ = r.result(t)
	})
	r.waitFor(t, func() bool {
		select {
		case <-r.done:
			t.Fatalf("server exited before listening: %v", r.err)
		default:
		}
		return d.web.Addr() != nil
	})
	scheme := "http"
	if cfg.tls != nil {
		scheme = "https"
	}
	r.base = scheme + "://" + d.web.Addr().String()
	r.waitFor(t, func() bool {
		resp, err := r.client.Get(r.base + "/readyz")
		if err != nil {
			return false
		}
		_, err = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return err == nil && resp.StatusCode == http.StatusOK
	})
	return r
}

func (r *runningService) waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func (r *runningService) result(t *testing.T) error {
	t.Helper()
	select {
	case <-r.done:
		return r.err
	case <-time.After(5 * time.Second):
		t.Fatal("service did not stop")
		return nil
	}
}

func (r *runningService) request(t *testing.T, method, path, media, body string, headers map[string]string, want int) (string, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, r.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if media != "" {
		req.Header.Set("Content-Type", media)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != want {
		t.Fatalf("%s %s: status=%d body=%q read err=%v, want status=%d", method, path, resp.StatusCode, payload, err, want)
	}
	return string(payload), resp.Header
}

func (r *runningService) grpcClient(t *testing.T) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(r.endpoint.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func requireContains(t *testing.T, text, want string) {
	t.Helper()
	if !strings.Contains(text, want) {
		t.Fatalf("got %q, want substring %q", text, want)
	}
}

func TestJournalHTTPAndNativeGRPC(t *testing.T) {
	r := launch(t, testConfig(), nil)
	body, _ := r.request(t, "GET", "/v1/entries/1", "", "", nil, 200)
	requireContains(t, body, "journal initialized")
	body, _ = r.request(t, "GET", "/v1/entries/99", "", "", nil, 404)
	requireContains(t, body, "NOT_FOUND")

	body, _ = r.request(t, "POST", "/v1/entries:append", "application/x-ndjson",
		"{\"text\":\"from HTTP 1\"}\n{\"text\":\"from HTTP 2\"}\n", nil, 200)
	requireContains(t, body, `"count":2`)
	body, header := r.request(t, "GET", "/v1/entries:replay?after=3", "", "", nil, 200)
	requireContains(t, header.Get("Content-Type"), "application/x-ndjson")
	requireContains(t, body, "from HTTP 2")

	body, header = r.request(t, "GET", "/v1/entries:events", "", "",
		map[string]string{"Last-Event-ID": "3"}, 200)
	requireContains(t, header.Get("Content-Type"), "text/event-stream")
	requireContains(t, body, "id: 4")
	requireContains(t, body, "from HTTP 2")
	if strings.Contains(body, "id: 3") {
		t.Fatalf("SSE replay included the resume cursor: %s", body)
	}

	body, _ = r.request(t, "POST", "/v1/attachments:inspect", "application/octet-stream", "\x00\xffdemo", nil, 200)
	requireContains(t, body, `"bytes":6`)
	body, header = r.request(t, "GET", "/v1/entries:export?after=3", "", "", nil, 200)
	requireContains(t, header.Get("Content-Type"), "text/plain")
	if body != "4\tfrom HTTP 2\n" {
		t.Fatalf("raw export = %q", body)
	}

	client := journalv1.NewJournalServiceClient(r.grpcClient(t))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	entry, err := client.Get(ctx, &journalv1.GetRequest{Id: "4"})
	if err != nil || entry.GetText() != "from HTTP 2" {
		t.Fatalf("gRPC Get: entry=%v err=%v", entry, err)
	}
	appendStream, err := client.Append(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := appendStream.Send(&journalv1.AppendRequest{Text: "from gRPC"}); err != nil {
		t.Fatal(err)
	}
	count, err := appendStream.CloseAndRecv()
	if err != nil || count.GetCount() != 1 {
		t.Fatalf("gRPC Append: reply=%v err=%v", count, err)
	}
	replay, err := client.Replay(ctx, &journalv1.ReplayRequest{After: "4"})
	if err != nil {
		t.Fatal(err)
	}
	entry, err = replay.Recv()
	if err != nil || entry.GetText() != "from gRPC" {
		t.Fatalf("gRPC Replay: entry=%v err=%v", entry, err)
	}
	session, err := client.Session(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Send(&journalv1.AppendRequest{Text: "gRPC session"}); err != nil {
		t.Fatal(err)
	}
	if got, err := session.Recv(); err != nil || got.GetText() != "gRPC session" {
		t.Fatalf("gRPC Session: entry=%v err=%v", got, err)
	}
	if err := session.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("gRPC session did not end: %v", err)
	}

	r.app.Stop()
	if err := r.result(t); err != nil {
		t.Fatal(err)
	}
	if r.store.Check(t.Context()) == nil {
		t.Fatal("shared resource was not cleaned up")
	}
}

func TestJournalWebSocketFrames(t *testing.T) {
	r := launch(t, testConfig(), nil)
	url := "ws" + strings.TrimPrefix(r.base, "http") + "/v1/entries:session"
	for _, tc := range []struct {
		name, subprotocol string
		frame             int
	}{
		{"ProtoJSON", "", websocket.TextMessage},
		{"Protobuf", trans.ProtobufSubprotocol, websocket.BinaryMessage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
			if tc.subprotocol != "" {
				dialer.Subprotocols = []string{tc.subprotocol}
			}
			socket, resp, err := dialer.DialContext(t.Context(), url, nil)
			if err != nil {
				if resp != nil {
					body, _ := io.ReadAll(resp.Body)
					resp.Body.Close()
					t.Logf("handshake status=%d body=%q", resp.StatusCode, body)
				}
				t.Fatal(err)
			}
			defer socket.Close()
			if got := socket.Subprotocol(); got != tc.subprotocol {
				t.Fatalf("negotiated %q, want %q", got, tc.subprotocol)
			}
			if err := socket.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatal(err)
			}
			payload := []byte(fmt.Sprintf(`{"text":%q}`, tc.name))
			if tc.frame == websocket.BinaryMessage {
				payload, err = proto.Marshal(&journalv1.AppendRequest{Text: tc.name})
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := socket.WriteMessage(tc.frame, payload); err != nil {
				t.Fatal(err)
			}
			kind, body, err := socket.ReadMessage()
			if err != nil || kind != tc.frame {
				t.Fatalf("frame=%d body=%q err=%v", kind, body, err)
			}
			if tc.frame == websocket.BinaryMessage {
				var entry journalv1.Entry
				if err := proto.Unmarshal(body, &entry); err != nil || entry.GetText() != tc.name {
					t.Fatalf("message=%v err=%v", &entry, err)
				}
			} else {
				requireContains(t, string(body), tc.name)
			}
			if err := socket.WriteMessage(websocket.TextMessage, nil); err != nil {
				t.Fatal(err)
			}
			if _, _, err := socket.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseNormalClosure) {
				t.Fatalf("expected normal close after half-close, got %v", err)
			}
		})
	}

	socket, _, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	if err := socket.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := socket.WriteMessage(websocket.TextMessage, []byte(`{"text":"still connected at shutdown"}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := socket.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	r.app.Stop()
	if _, _, err := socket.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseGoingAway) {
		t.Fatalf("gateway did not drain the open WebSocket: %v", err)
	}
	if err := r.result(t); err != nil {
		t.Fatal(err)
	}
}

func TestDependencyHealthAndUnexpectedExit(t *testing.T) {
	r := launch(t, testConfig(), nil)
	health := healthv1.NewHealthClient(r.grpcClient(t))
	grpcStatus := func(want healthv1.HealthCheckResponse_ServingStatus) {
		r.waitFor(t, func() bool {
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()
			res, err := health.Check(ctx, &healthv1.HealthCheckRequest{})
			return err == nil && res.GetStatus() == want
		})
	}
	grpcStatus(healthv1.HealthCheckResponse_SERVING)
	r.request(t, "POST", "/demo/dependency/down", "", "", nil, 204)
	body, _ := r.request(t, "GET", "/readyz", "", "", nil, 503)
	if strings.TrimSpace(body) != "journal" {
		t.Fatalf("readiness exposed more than the failing check name: %q", body)
	}
	r.request(t, "GET", "/livez", "", "", nil, 200)
	grpcStatus(healthv1.HealthCheckResponse_NOT_SERVING)

	r.request(t, "POST", "/demo/dependency/up", "", "", nil, 204)
	r.request(t, "GET", "/readyz", "", "", nil, 200)
	grpcStatus(healthv1.HealthCheckResponse_SERVING)
	r.endpoint.Server().Stop()
	err := r.result(t)
	if !errors.Is(err, srv.ErrExited) {
		t.Fatalf("expected endpoint exit: %v", err)
	}
	requirePhase(t, err, "grpc", srv.PhaseRun)
}

func requirePhase(t *testing.T, err error, component string, phase srv.Phase) {
	t.Helper()
	if !hasPhase(err, component, phase) {
		t.Fatalf("expected %s/%s in %v", component, phase, err)
	}
}

func hasPhase(err error, component string, phase srv.Phase) bool {
	switch value := err.(type) {
	case *srv.Error:
		return value.Component == component && value.Phase == phase
	case interface{ Unwrap() []error }:
		for _, inner := range value.Unwrap() {
			if hasPhase(inner, component, phase) {
				return true
			}
		}
	case interface{ Unwrap() error }:
		return hasPhase(value.Unwrap(), component, phase)
	}
	return false
}

func TestStartupFailureRollsBackGRPCAndJournal(t *testing.T) {
	d, err := newService(testConfig(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	d.app.Add(srv.Hook("fail", func(context.Context) error {
		return errors.New("injected startup failure")
	}, nil))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err = d.app.Run(ctx)
	requirePhase(t, err, "fail", srv.PhaseStart)
	if d.store.Check(t.Context()) == nil {
		t.Fatal("startup rollback did not close the journal")
	}
	if err := d.endpoint.Wait(); err != nil {
		t.Fatalf("gRPC rollback returned %v", err)
	}
	if err := d.web.Wait(); err != nil {
		t.Fatalf("HTTP rollback returned %v", err)
	}
}

func TestHTTPOverTLS(t *testing.T) {
	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	defer fixture.Close()
	cfg := testConfig()
	cfg.tls = fixture.TLS.Clone()
	r := launch(t, cfg, fixture.Client())
	r.request(t, "GET", "/v1/entries/1", "", "", nil, 200)
}

func TestShutdownClosesOrTimesOutFaultInjection(t *testing.T) {
	for _, tc := range []struct {
		name     string
		blockFor time.Duration
	}{
		{"force-close", 0},
		{"blocked-close", time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.lifecycle.ShutdownTimeout = 500 * time.Millisecond
			r := launch(t, cfg, nil, srv.Drain("fault-injection", stuckDrain{blockFor: tc.blockFor}))
			r.app.Stop()
			err := r.result(t)
			requirePhase(t, err, "fault-injection", srv.PhaseShutdown)
			if got := hasPhase(err, "fault-injection", srv.PhaseClose); got != (tc.blockFor > 0) {
				t.Fatalf("unexpected close result: %v", err)
			}
			if r.store.Check(t.Context()) == nil {
				t.Fatal("shared resource was not cleaned up after forced shutdown")
			}
		})
	}
}

// stuckDrain never finishes Shutdown, so srv must fall back to Close, which
// itself blocks for blockFor.
type stuckDrain struct{ blockFor time.Duration }

func (stuckDrain) Shutdown(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (d stuckDrain) Close() error {
	time.Sleep(d.blockFor)
	return nil
}
