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

	ordersv1 "github.com/luminyra/srv/examples/service/orders/v1"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/sse"
	"github.com/luminyra/trans/ws"
	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type problemResponse struct {
	Title  string `json:"title"`
	Status int    `json:"status"`
	Code   string `json:"code"`
	Detail string `json:"detail"`
}

func assertProblem(t *testing.T, body string, status int, code, detail string) {
	t.Helper()
	var decoded problemResponse
	want := problemResponse{Title: http.StatusText(status), Status: status, Code: code, Detail: detail}
	if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded != want {
		t.Fatalf("problem = %s, decode error = %v, want %+v", body, err, want)
	}
	for _, private := range []string{"order lookup outside stored orders", "invalid order", "order store is marked down", "order_id", "limit_bytes", "stacktrace", "sku_bytes"} {
		if strings.Contains(body, private) {
			t.Fatalf("problem exposed private information %q: %s", private, body)
		}
	}
}

func TestHTTPErrorResponses(t *testing.T) {
	r := launch(t, testConfig(), nil)
	tests := []struct {
		name, method, path, media, body string
		want                            int
		code, detail                    string
		headers                         map[string]string
	}{
		{name: "unary not found", method: "GET", path: "/v1/orders/99",
			want: 404, code: "NOT_FOUND", detail: "order not found"},
		{name: "unary invalid ID", method: "GET", path: "/v1/orders/bad",
			want: 400, code: "INVALID_ARGUMENT", detail: "id must be a positive integer"},
		{name: "NDJSON rejected before first result", method: "GET", path: "/v1/orders?after=-1",
			want: 400, code: "INVALID_ARGUMENT", detail: "after must be a nonnegative integer"},
		{name: "SSE rejected before first event", method: "GET", path: "/v1/orders:events",
			headers: map[string]string{"Last-Event-ID": "-1"},
			want:    400, code: "INVALID_ARGUMENT", detail: "after must be a nonnegative integer"},
		{name: "binary download rejected before first chunk", method: "GET", path: "/v1/orders:export?after=-1",
			want: 400, code: "INVALID_ARGUMENT", detail: "after must be a nonnegative integer"},
		{name: "NDJSON request stream rejects empty SKU", method: "POST", path: "/v1/orders:batchCreate",
			media: "application/x-ndjson", body: `{"sku":"","customer":"alice","quantity":1}`,
			want: 400, code: "INVALID_ARGUMENT", detail: "sku must contain 1 to 256 bytes without tabs or line breaks"},
		{name: "NDJSON request stream rejects a tab in the SKU", method: "POST", path: "/v1/orders:batchCreate",
			media: "application/x-ndjson", body: `{"sku":"SKU-TEA\tSKU-MUG","customer":"alice","quantity":1}`,
			want: 400, code: "INVALID_ARGUMENT", detail: "sku must contain 1 to 256 bytes without tabs or line breaks"},
		{name: "NDJSON request stream rejects a missing customer", method: "POST", path: "/v1/orders:batchCreate",
			media: "application/x-ndjson", body: `{"sku":"SKU-TEA","quantity":1}`,
			want: 400, code: "INVALID_ARGUMENT", detail: "customer is required"},
		{name: "NDJSON request stream rejects a blank customer", method: "POST", path: "/v1/orders:batchCreate",
			media: "application/x-ndjson", body: `{"sku":"SKU-TEA","customer":"  ","quantity":1}`,
			want: 400, code: "INVALID_ARGUMENT", detail: "customer is required"},
		{name: "NDJSON request stream rejects a missing quantity", method: "POST", path: "/v1/orders:batchCreate",
			media: "application/x-ndjson", body: `{"sku":"SKU-TEA","customer":"alice"}`,
			want: 400, code: "INVALID_ARGUMENT", detail: "quantity must be positive"},
		{name: "NDJSON request stream rejects a negative quantity", method: "POST", path: "/v1/orders:batchCreate",
			media: "application/x-ndjson", body: `{"sku":"SKU-TEA","customer":"alice","quantity":-1}`,
			want: 400, code: "INVALID_ARGUMENT", detail: "quantity must be positive"},
		{name: "WebSocket handshake without upgrade", method: "GET", path: "/v1/orders:session",
			want: 400, code: "INVALID_ARGUMENT", detail: "Bad Request"},
		{name: "plain HTTP handler uses the gateway writer", method: "POST", path: "/demo/dependency/unknown",
			want: 400, code: "INVALID_ARGUMENT", detail: "use up or down"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body, header := r.request(t, tc.method, tc.path, tc.media, tc.body, tc.headers, tc.want)
			if got := header.Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}
			assertProblem(t, body, tc.want, tc.code, tc.detail)
		})
	}
}

func TestOrderResponseAcrossHTTPAndGRPC(t *testing.T) {
	r := launch(t, testConfig(), nil)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	client := ordersv1.NewOrderServiceClient(r.grpcClient(t))
	order, err := client.GetOrder(ctx, &ordersv1.GetOrderRequest{Id: "1"})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := r.request(t, "GET", "/v1/orders/1", "", "", nil, 200)
	var decoded ordersv1.Order
	if err := protojson.Unmarshal([]byte(body), &decoded); err != nil || !proto.Equal(order, &decoded) {
		t.Fatalf("HTTP = %s, native gRPC = %v, decode error = %v", body, order, err)
	}

	body, headers := r.request(t, "GET", "/v1/orders/99", "", "", nil, 404)
	if headers.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("unexpected error Content-Type: %v", headers)
	}
	assertProblem(t, body, 404, "NOT_FOUND", "order not found")
	_, err = client.GetOrder(ctx, &ordersv1.GetOrderRequest{Id: "99"})
	wantStatus(t, err, codes.NotFound, "order not found")
	requireSameReason(t, body, err, "ORDER_NOT_FOUND", "https://orders.example.com/problems/order-not-found")
	session, err := client.OrderSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Send(&ordersv1.CreateOrderRequest{Sku: " ", Customer: "alice", Quantity: 1}); err != nil {
		t.Fatal(err)
	}
	_, err = session.Recv()
	wantStatus(t, err, codes.InvalidArgument, "sku must contain 1 to 256 bytes without tabs or line breaks")

	r.request(t, "POST", "/demo/dependency/down", "", "", nil, 204)
	body, _ = r.request(t, "GET", "/v1/orders/1", "", "", nil, 503)
	assertProblem(t, body, 503, "UNAVAILABLE", "order store is offline")
	_, err = client.GetOrder(ctx, &ordersv1.GetOrderRequest{Id: "1"})
	wantStatus(t, err, codes.Unavailable, "order store is offline")
	requireSameReason(t, body, err, "ORDER_STORE_OFFLINE", "https://orders.example.com/problems/order-store-offline")
}

func requireSameReason(t *testing.T, body string, grpcErr error, reason, wantType string) {
	t.Helper()
	details := status.Convert(grpcErr).Details()
	if len(details) != 1 {
		t.Fatalf("gRPC details = %v, want one ErrorInfo", details)
	}
	info, ok := details[0].(*errdetails.ErrorInfo)
	if !ok || info.GetDomain() != "orders.example.com" || info.GetReason() != reason || len(info.GetMetadata()) != 0 {
		t.Fatalf("gRPC ErrorInfo = %v, want orders.example.com/%s and no private metadata", details[0], reason)
	}
	httpInfo := requireHTTPReason(t, body, wantType)
	if !proto.Equal(info, httpInfo) {
		t.Fatalf("HTTP ErrorInfo = %v, gRPC ErrorInfo = %v", httpInfo, info)
	}
}

func requireHTTPReason(t *testing.T, body, wantType string) *errdetails.ErrorInfo {
	t.Helper()
	var problem struct {
		Type    string            `json:"type"`
		Details []json.RawMessage `json:"details"`
	}
	if err := json.Unmarshal([]byte(body), &problem); err != nil || problem.Type != wantType || len(problem.Details) != 1 {
		t.Fatalf("HTTP problem = %s, decode error = %v, want type %q and one detail", body, err, wantType)
	}
	var detail anypb.Any
	if err := protojson.Unmarshal(problem.Details[0], &detail); err != nil {
		t.Fatal(err)
	}
	var httpInfo errdetails.ErrorInfo
	if err := detail.UnmarshalTo(&httpInfo); err != nil {
		t.Fatal(err)
	}
	return &httpInfo
}

func wantStatus(t *testing.T, err error, code codes.Code, message string) {
	t.Helper()
	got := status.Convert(err)
	if got.Code() != code || got.Message() != message {
		t.Fatalf("gRPC status = %v, want %v with %q", got, code, message)
	}
}

func TestWebSocketErrorAfterUpgrade(t *testing.T) {
	r := launch(t, testConfig(), nil)
	url := "ws" + strings.TrimPrefix(r.base, "http") + "/v1/orders:session"
	invalidOrder, err := proto.Marshal(&ordersv1.CreateOrderRequest{Sku: " ", Customer: "alice", Quantity: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, subprotocol string
		frame             ws.MessageType
		payload           []byte
	}{
		{"JSON", "", ws.Text, []byte(`{"sku":" ","customer":"alice","quantity":1}`)},
		{"Protobuf", rest.ProtobufSubprotocol, ws.Binary, invalidOrder},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dialer := ws.Dialer{HandshakeTimeout: time.Second}
			if tc.subprotocol != "" {
				dialer.Subprotocols = []string{tc.subprotocol}
			}
			socket, response, err := dialer.Dial(t.Context(), url)
			if err != nil {
				t.Fatal(err)
			}
			defer socket.Close()
			if response.StatusCode != http.StatusSwitchingProtocols {
				t.Fatalf("upgrade status = %d", response.StatusCode)
			}
			if err := socket.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			if err := socket.WriteMessage(tc.frame, tc.payload); err != nil {
				t.Fatal(err)
			}
			_, _, err = socket.ReadMessage()
			// The gateway closes with 4000 plus the backend's gRPC code.
			if closed, ok := errors.AsType[*ws.CloseError](err); !ok || closed.Code != 4000+int(codes.InvalidArgument) {
				t.Fatalf("close = %v, want %d", err, 4000+int(codes.InvalidArgument))
			}
		})
	}
}

type interruptedOrderList struct {
	ordersv1.UnimplementedOrderServiceServer
}

func (interruptedOrderList) ListOrders(_ *ordersv1.ListOrdersRequest, stream grpc.ServerStreamingServer[ordersv1.Order]) error {
	if err := stream.Send(&ordersv1.Order{Id: "1", Customer: "alice", Sku: "SKU-TEA", Quantity: 2, Status: "PAID"}); err != nil {
		return err
	}
	return orderStoreUnavailable()
}

func (interruptedOrderList) ExportOrders(_ *ordersv1.ListOrdersRequest, stream grpc.ServerStreamingServer[httpbody.HttpBody]) error {
	if err := stream.Send(&httpbody.HttpBody{ContentType: "text/csv; charset=utf-8", Data: []byte(csvHeader)}); err != nil {
		return err
	}
	return orderStoreUnavailable()
}

func TestFailuresAfterHTTPStreamStarts(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	gateway := rest.New(server, rest.Options{SSE: &sse.Server{Logger: slog.New(slog.DiscardHandler)}, WebSocket: &ws.Server{}})
	if err := ordersv1.RegisterOrderServiceTrans(gateway, interruptedOrderList{}); err != nil {
		t.Fatal(err)
	}
	web := httptest.NewServer(gateway)
	defer web.Close()
	client := web.Client()
	client.Timeout = 2 * time.Second

	t.Run("NDJSON sends a terminal problem line", func(t *testing.T) {
		res, err := client.Get(web.URL + "/v1/orders")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%q err=%v", res.StatusCode, data, err)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected one result and one error, got %q", data)
		}
		requireContains(t, lines[0], `"result"`)
		requireContains(t, lines[0], "SKU-TEA")
		var terminal struct {
			Error json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal([]byte(lines[1]), &terminal); err != nil {
			t.Fatal(err)
		}
		assertProblem(t, string(terminal.Error), 503, "UNAVAILABLE", "order store is offline")
		info := requireHTTPReason(t, string(terminal.Error), "https://orders.example.com/problems/order-store-offline")
		if info.GetReason() != "ORDER_STORE_OFFLINE" || info.GetDomain() != "orders.example.com" {
			t.Fatalf("unexpected terminal ErrorInfo: %v", info)
		}
	})

	t.Run("SSE ends after its last event", func(t *testing.T) {
		res, err := client.Get(web.URL + "/v1/orders:events")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%q err=%v", res.StatusCode, data, err)
		}
		body := string(data)
		if strings.Count(body, "data: ") != 1 || !strings.Contains(body, "id: 1") || !strings.Contains(body, "SKU-TEA") {
			t.Fatalf("unexpected SSE events: %q", body)
		}
	})

	t.Run("raw download ends with a truncated response", func(t *testing.T) {
		res, err := client.Get(web.URL + "/v1/orders:export")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if !errors.Is(err, io.ErrUnexpectedEOF) || res.StatusCode != http.StatusOK || string(data) != csvHeader {
			t.Fatalf("status=%d body=%q err=%v, want an interrupted download", res.StatusCode, data, err)
		}
	})
}
