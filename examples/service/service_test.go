//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/srv"
	ordersv1 "github.com/luminyra/srv/examples/service/orders/v1"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/ws"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/encoding/protojson"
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

const csvHeader = "id,customer,sku,quantity,status\r\n"

func requireOrderJSON(t *testing.T, payload []byte, want *ordersv1.Order) {
	t.Helper()
	var got ordersv1.Order
	if err := protojson.Unmarshal(payload, &got); err != nil || !proto.Equal(&got, want) {
		t.Fatalf("order = %s, decode error = %v, want %v", payload, err, want)
	}
}

func TestOrderHTTPAndNativeGRPC(t *testing.T) {
	r := launch(t, testConfig(), nil)
	body, _ := r.request(t, "GET", "/v1/orders/1", "", "", nil, 200)
	requireOrderJSON(t, []byte(body), &ordersv1.Order{Id: "1", Customer: "alice", Sku: "SKU-TEA", Quantity: 2, Status: "PAID"})
	body, _ = r.request(t, "GET", "/v1/orders/2", "", "", nil, 200)
	requireOrderJSON(t, []byte(body), &ordersv1.Order{Id: "2", Customer: "bob", Sku: "SKU-MUG", Quantity: 1, Status: "SHIPPED"})
	body, _ = r.request(t, "GET", "/v1/orders/99", "", "", nil, 404)
	requireContains(t, body, "NOT_FOUND")

	body, _ = r.request(t, "POST", "/v1/orders:batchCreate", "application/x-ndjson",
		`{"sku":"SKU-CUP","customer":"alice","quantity":2}
{"sku":"SKU-POT","customer":"carol","quantity":3}
`, nil, 200)
	requireContains(t, body, `"count":2`)
	body, header := r.request(t, "GET", "/v1/orders?after=3", "", "", nil, 200)
	requireContains(t, header.Get("Content-Type"), "application/x-ndjson")
	want := &ordersv1.Order{Id: "4", Customer: "carol", Sku: "SKU-POT", Quantity: 3, Status: "PENDING"}
	var record struct{ Result json.RawMessage }
	if err := json.Unmarshal([]byte(body), &record); err != nil {
		t.Fatal(err)
	}
	requireOrderJSON(t, record.Result, want)

	body, header = r.request(t, "GET", "/v1/orders:events", "", "",
		map[string]string{"Last-Event-ID": "3"}, 200)
	requireContains(t, header.Get("Content-Type"), "text/event-stream")
	id, data, _ := strings.Cut(strings.TrimSpace(body), "\n")
	if id != "id: 4" || !strings.HasPrefix(data, "data: ") {
		t.Fatalf("unexpected resumed event: %q", body)
	}
	requireOrderJSON(t, []byte(strings.TrimPrefix(data, "data: ")), want)

	body, header = r.request(t, "GET", "/v1/orders:export?after=3", "", "", nil, 200)
	if header.Get("Content-Type") != "text/csv; charset=utf-8" || body != csvHeader+"4,carol,SKU-POT,3,PENDING\r\n" {
		t.Fatalf("CSV export: content-type=%q body=%q", header.Get("Content-Type"), body)
	}

	client := ordersv1.NewOrderServiceClient(r.grpcClient(t))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	order, err := client.GetOrder(ctx, &ordersv1.GetOrderRequest{Id: "4"})
	if err != nil || !proto.Equal(order, want) {
		t.Fatalf("gRPC GetOrder: order=%v err=%v, want %v", order, err, want)
	}
	createStream, err := client.CreateOrders(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := createStream.Send(&ordersv1.CreateOrderRequest{Sku: "SKU-PLATE", Customer: "bob", Quantity: 6}); err != nil {
		t.Fatal(err)
	}
	count, err := createStream.CloseAndRecv()
	if err != nil || count.GetCount() != 1 {
		t.Fatalf("gRPC CreateOrders: reply=%v err=%v", count, err)
	}
	replay, err := client.ListOrders(ctx, &ordersv1.ListOrdersRequest{After: "4"})
	if err != nil {
		t.Fatal(err)
	}
	order, err = replay.Recv()
	want = &ordersv1.Order{Id: "5", Sku: "SKU-PLATE", Customer: "bob", Quantity: 6, Status: "PENDING"}
	if err != nil || !proto.Equal(order, want) {
		t.Fatalf("gRPC ListOrders: order=%v err=%v, want %v", order, err, want)
	}
	session, err := client.OrderSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Send(&ordersv1.CreateOrderRequest{Sku: "SKU-BOWL", Customer: "alice", Quantity: 4}); err != nil {
		t.Fatal(err)
	}
	want = &ordersv1.Order{Id: "6", Sku: "SKU-BOWL", Customer: "alice", Quantity: 4, Status: "PENDING"}
	if got, err := session.Recv(); err != nil || !proto.Equal(got, want) {
		t.Fatalf("gRPC OrderSession: order=%v err=%v, want %v", got, err, want)
	}
	if err := session.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("native order session did not end: %v", err)
	}

	r.app.Stop()
	if err := r.result(t); err != nil {
		t.Fatal(err)
	}
	if r.store.Check(t.Context()) == nil {
		t.Fatal("shared resource was not cleaned up")
	}
}

func TestShipmentLabelUpload(t *testing.T) {
	r := launch(t, testConfig(), nil)
	const label = "%PDF-1.7\nlabel\x00\xff"
	const endpoint = "/v1/shipments:uploadLabel"
	body, _ := r.request(t, "POST", endpoint, "application/pdf", label, nil, 200)
	var response ordersv1.UploadShipmentLabelResponse
	if err := protojson.Unmarshal([]byte(body), &response); err != nil || response.GetContentType() != "application/pdf" || response.GetSizeBytes() != int32(len(label)) {
		t.Fatalf("upload response = %s, decode error = %v", body, err)
	}

	// An oversized replacement must leave the last complete label intact.
	body, header := r.request(t, "POST", endpoint, "image/png", strings.Repeat("x", (1<<20)+1), nil, 429)
	if header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("oversized upload content type = %q", header.Get("Content-Type"))
	}
	assertProblem(t, body, 429, "RESOURCE_EXHAUSTED", "shipment label exceeds 1 MiB")
	r.store.mu.RLock()
	defer r.store.mu.RUnlock()
	if got := r.store.lastLabel; got.GetContentType() != "application/pdf" || string(got.GetData()) != label {
		t.Fatalf("stored label content type = %q, size = %d", got.GetContentType(), len(got.GetData()))
	}
}

func TestOrderCSVExport(t *testing.T) {
	r := launch(t, testConfig(), nil)
	body, header := r.request(t, "GET", "/v1/orders:export?after=-1", "", "", nil, 400)
	if header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("invalid cursor content type = %q", header.Get("Content-Type"))
	}
	assertProblem(t, body, 400, "INVALID_ARGUMENT", "after must be a nonnegative integer")

	body, header = r.request(t, "GET", "/v1/orders:export?after=2", "", "", nil, 200)
	if body != csvHeader || header.Get("Content-Type") != "text/csv; charset=utf-8" {
		t.Fatalf("empty export: content-type=%q body=%q", header.Get("Content-Type"), body)
	}

	r.request(t, "POST", "/v1/orders:batchCreate", "application/x-ndjson",
		`{"sku":"SKU-\"XL\",PAIR","customer":"alice\rsmith","quantity":2}`, nil, 200)
	body, _ = r.request(t, "GET", "/v1/orders:export?after=2", "", "", nil, 200)
	want := csvHeader + "3,\"alice\rsmith\"," + `"SKU-""XL"",PAIR",2,PENDING` + "\r\n"
	if body != want {
		t.Fatalf("export = %q, want %q", body, want)
	}

	r.request(t, "POST", "/demo/dependency/down", "", "", nil, 204)
	body, header = r.request(t, "GET", "/v1/orders:export", "", "", nil, 503)
	if header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("failed export content type = %q", header.Get("Content-Type"))
	}
	assertProblem(t, body, 503, "UNAVAILABLE", "order store is offline")
}

func TestOrderWebSocketFrames(t *testing.T) {
	r := launch(t, testConfig(), nil)
	url := "ws" + strings.TrimPrefix(r.base, "http") + "/v1/orders:session"
	for _, tc := range []struct {
		name, subprotocol, orderID string
		frame                      ws.MessageType
	}{
		{"ProtoJSON", "", "3", ws.Text},
		{"Protobuf", rest.ProtobufSubprotocol, "4", ws.Binary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dialer := ws.Dialer{HandshakeTimeout: 2 * time.Second}
			if tc.subprotocol != "" {
				dialer.Subprotocols = []string{tc.subprotocol}
			}
			socket, resp, err := dialer.Dial(t.Context(), url)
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
			req := &ordersv1.CreateOrderRequest{Customer: "carol", Sku: "SKU-MUG", Quantity: 2}
			var payload []byte
			if tc.frame == ws.Binary {
				payload, err = proto.Marshal(req)
			} else {
				payload, err = protojson.Marshal(req)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := socket.WriteMessage(tc.frame, payload); err != nil {
				t.Fatal(err)
			}
			kind, body, err := socket.ReadMessage()
			if err != nil || kind != tc.frame {
				t.Fatalf("frame=%d body=%q err=%v", kind, body, err)
			}
			want := &ordersv1.Order{Id: tc.orderID, Customer: "carol", Sku: "SKU-MUG", Quantity: 2, Status: "PENDING"}
			if tc.frame == ws.Binary {
				var order ordersv1.Order
				if err := proto.Unmarshal(body, &order); err != nil || !proto.Equal(&order, want) {
					t.Fatalf("message=%v err=%v", &order, err)
				}
			} else {
				requireOrderJSON(t, body, want)
			}
			if err := socket.WriteMessage(ws.Text, nil); err != nil {
				t.Fatal(err)
			}
			if _, _, err := socket.ReadMessage(); !isClose(err, ws.CloseNormal) {
				t.Fatalf("expected normal close after half-close, got %v", err)
			}
		})
	}

	socket, _, err := new(ws.Dialer).Dial(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	if err := socket.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := socket.WriteMessage(ws.Text, []byte(`{"sku":"SKU-CUP","customer":"bob","quantity":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := socket.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	r.app.Stop()
	if _, _, err := socket.ReadMessage(); !isClose(err, ws.CloseGoingAway) {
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
	if strings.TrimSpace(body) != "orders" {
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

func TestStartupFailureRollsBackGRPCAndOrderStore(t *testing.T) {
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
		t.Fatal("startup rollback did not close the order store")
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
	r.request(t, "GET", "/v1/orders/1", "", "", nil, 200)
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

// isClose reports whether err is a close frame with code.
func isClose(err error, code int) bool {
	closed, ok := errors.AsType[*ws.CloseError](err)
	return ok && closed.Code == code
}
