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

	"github.com/gorilla/websocket"
	journalv1 "github.com/luminyra/srv/examples/service/journal/v1"
	"github.com/luminyra/trans"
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
	for _, private := range []string{"journal lookup outside stored entries", "invalid journal", "journal backing store", "entry_id", "limit_bytes", "stacktrace", "text_bytes"} {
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
		{name: "unary not found", method: "GET", path: "/v1/entries/99",
			want: 404, code: "NOT_FOUND", detail: "entry not found"},
		{name: "unary invalid ID", method: "GET", path: "/v1/entries/bad",
			want: 400, code: "INVALID_ARGUMENT", detail: "id must be a positive integer"},
		{name: "NDJSON rejected before first result", method: "GET", path: "/v1/entries:replay?after=-1",
			want: 400, code: "INVALID_ARGUMENT", detail: "after must be a nonnegative integer"},
		{name: "SSE rejected before first event", method: "GET", path: "/v1/entries:events",
			headers: map[string]string{"Last-Event-ID": "-1"},
			want:    400, code: "INVALID_ARGUMENT", detail: "after must be a nonnegative integer"},
		{name: "binary download rejected before first chunk", method: "GET", path: "/v1/entries:export?after=-1",
			want: 400, code: "INVALID_ARGUMENT", detail: "after must be a nonnegative integer"},
		{name: "NDJSON request stream rejects empty text", method: "POST", path: "/v1/entries:append",
			media: "application/x-ndjson", body: "{\"text\":\"\"}\n",
			want: 400, code: "INVALID_ARGUMENT", detail: "text must contain 1 to 256 bytes"},
		{name: "raw upload exceeds the journal quota", method: "POST", path: "/v1/attachments:inspect",
			media: "application/octet-stream", body: strings.Repeat("x", (1<<20)+1),
			want: 429, code: "RESOURCE_EXHAUSTED", detail: "attachment exceeds 1 MiB"},
		{name: "WebSocket handshake without upgrade", method: "GET", path: "/v1/entries:session",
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

func TestJournalResponseAcrossHTTPAndGRPC(t *testing.T) {
	r := launch(t, testConfig(), nil)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	client := journalv1.NewJournalServiceClient(r.grpcClient(t))
	entry, err := client.Get(ctx, &journalv1.GetRequest{Id: "1"})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := r.request(t, "GET", "/v1/entries/1", "", "", nil, 200)
	var decoded journalv1.Entry
	if err := protojson.Unmarshal([]byte(body), &decoded); err != nil || !proto.Equal(entry, &decoded) {
		t.Fatalf("HTTP = %s, native gRPC = %v, decode error = %v", body, entry, err)
	}

	body, headers := r.request(t, "GET", "/v1/entries/99", "", "", nil, 404)
	if headers.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("unexpected error Content-Type: %v", headers)
	}
	assertProblem(t, body, 404, "NOT_FOUND", "entry not found")
	_, err = client.Get(ctx, &journalv1.GetRequest{Id: "99"})
	wantStatus(t, err, codes.NotFound, "entry not found")
	requireSameReason(t, body, err, "ENTRY_NOT_FOUND", "https://journal.luminyra.dev/problems/entry-not-found")
	session, err := client.Session(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Send(&journalv1.AppendRequest{Text: " "}); err != nil {
		t.Fatal(err)
	}
	_, err = session.Recv()
	wantStatus(t, err, codes.InvalidArgument, "text must contain 1 to 256 bytes")

	r.request(t, "POST", "/demo/dependency/down", "", "", nil, 204)
	body, _ = r.request(t, "GET", "/v1/entries/1", "", "", nil, 503)
	assertProblem(t, body, 503, "UNAVAILABLE", "journal is offline")
	_, err = client.Get(ctx, &journalv1.GetRequest{Id: "1"})
	wantStatus(t, err, codes.Unavailable, "journal is offline")
	requireSameReason(t, body, err, "JOURNAL_OFFLINE", "https://journal.luminyra.dev/problems/journal-offline")
}

func requireSameReason(t *testing.T, body string, grpcErr error, reason, wantType string) {
	t.Helper()
	details := status.Convert(grpcErr).Details()
	if len(details) != 1 {
		t.Fatalf("gRPC details = %v, want one ErrorInfo", details)
	}
	info, ok := details[0].(*errdetails.ErrorInfo)
	if !ok || info.GetDomain() != "journal.luminyra.dev" || info.GetReason() != reason || len(info.GetMetadata()) != 0 {
		t.Fatalf("gRPC ErrorInfo = %v, want journal.luminyra.dev/%s and no private metadata", details[0], reason)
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
	url := "ws" + strings.TrimPrefix(r.base, "http") + "/v1/entries:session"
	for _, tc := range []struct {
		name, subprotocol string
		frame             int
		payload           []byte
	}{
		{"JSON", "", websocket.TextMessage, []byte(`{"text":" "}`)},
		// The binary payload encodes an AppendRequest whose text is a space.
		{"Protobuf", trans.ProtobufSubprotocol, websocket.BinaryMessage, []byte{0x0a, 0x01, ' '}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dialer := websocket.Dialer{HandshakeTimeout: time.Second}
			if tc.subprotocol != "" {
				dialer.Subprotocols = []string{tc.subprotocol}
			}
			socket, response, err := dialer.DialContext(t.Context(), url, nil)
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
			var closed *websocket.CloseError
			if !errors.As(err, &closed) || closed.Code != websocket.CloseInternalServerErr || closed.Text != "stream failed" {
				t.Fatalf("close = %v, want 1011 stream failed", err)
			}
		})
	}
}

type interruptedReplay struct {
	journalv1.UnimplementedJournalServiceServer
}

func (interruptedReplay) Replay(_ *journalv1.ReplayRequest, stream grpc.ServerStreamingServer[journalv1.Entry]) error {
	if err := stream.Send(&journalv1.Entry{Id: "1", Text: "first entry"}); err != nil {
		return err
	}
	return journalUnavailable()
}

func (interruptedReplay) Export(_ *journalv1.ReplayRequest, stream grpc.ServerStreamingServer[httpbody.HttpBody]) error {
	if err := stream.Send(&httpbody.HttpBody{ContentType: "text/plain", Data: []byte("first entry\n")}); err != nil {
		return err
	}
	return journalUnavailable()
}

func TestFailuresAfterHTTPStreamStarts(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	gateway := trans.NewGateway(server, trans.Options{SSE: &sse.Server{Logger: slog.New(slog.DiscardHandler)}, WebSocket: &ws.Server{}})
	if err := journalv1.RegisterJournalServiceTrans(gateway, interruptedReplay{}); err != nil {
		t.Fatal(err)
	}
	web := httptest.NewServer(gateway)
	defer web.Close()
	client := web.Client()
	client.Timeout = 2 * time.Second

	t.Run("NDJSON sends a terminal problem line", func(t *testing.T) {
		res, err := client.Get(web.URL + "/v1/entries:replay")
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
		requireContains(t, lines[0], "first entry")
		var terminal struct {
			Error json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal([]byte(lines[1]), &terminal); err != nil {
			t.Fatal(err)
		}
		assertProblem(t, string(terminal.Error), 503, "UNAVAILABLE", "journal is offline")
		info := requireHTTPReason(t, string(terminal.Error), "https://journal.luminyra.dev/problems/journal-offline")
		if info.GetReason() != "JOURNAL_OFFLINE" || info.GetDomain() != "journal.luminyra.dev" {
			t.Fatalf("unexpected terminal ErrorInfo: %v", info)
		}
	})

	t.Run("SSE ends after its last event", func(t *testing.T) {
		res, err := client.Get(web.URL + "/v1/entries:events")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%q err=%v", res.StatusCode, data, err)
		}
		body := string(data)
		if strings.Count(body, "data: ") != 1 || !strings.Contains(body, "id: 1") || !strings.Contains(body, "first entry") {
			t.Fatalf("unexpected SSE events: %q", body)
		}
	})

	t.Run("raw download ends with a truncated response", func(t *testing.T) {
		res, err := client.Get(web.URL + "/v1/entries:export")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if !errors.Is(err, io.ErrUnexpectedEOF) || res.StatusCode != http.StatusOK || string(data) != "first entry\n" {
			t.Fatalf("status=%d body=%q err=%v, want an interrupted download", res.StatusCode, data, err)
		}
	})
}
