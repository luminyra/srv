# srv multi-protocol journal example

An in-memory journal. One Protobuf service is exposed over native gRPC,
HTTP/JSON, streaming HTTP, SSE, and WebSocket. Entries appended through any
protocol can be read through the others. Two entries are seeded at startup.

## Run

From the root of a `srv` checkout:

```sh
cd examples/service
GOWORK=off go run .
```

The defaults are HTTP on `127.0.0.1:8080` and gRPC on `127.0.0.1:9090`. Change
them with `-http` and `-grpc`; `-help` lists the lifecycle flags. The
`/demo/dependency` route and gRPC reflection are meant for local exploration. Pass
`-tls-cert cert.pem -tls-key key.pem` to serve HTTPS. The example module uses
the `srv` in this repository through `replace`; its other dependencies are
pinned remote versions.

## Try each protocol

```sh
# HTTP/JSON query
curl -fsS http://127.0.0.1:8080/v1/entries/1

# Native gRPC query (grpcurl uses the local reflection service)
grpcurl -plaintext -d '{"id":"1"}' 127.0.0.1:9090 journal.v1.JournalService/Get

# HTTP request stream: upload several entries, get one summary
printf '{"text":"from HTTP"}\n{"text":"another entry"}\n' |
  curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  http://127.0.0.1:8080/v1/entries:append

# HTTP response stream: one NDJSON line per entry
curl -fsSN 'http://127.0.0.1:8080/v1/entries:replay?after=2'

# SSE: replay the entries after an event ID
curl -fsSN -H 'Last-Event-ID: 1' http://127.0.0.1:8080/v1/entries:events

# Raw byte upload and streaming download
printf 'attachment' | curl -fsS -H 'Content-Type: application/octet-stream' \
  --data-binary @- http://127.0.0.1:8080/v1/attachments:inspect
curl -fsSN http://127.0.0.1:8080/v1/entries:export
```

Open `http://127.0.0.1:8080/livez` in a browser and try WebSocket from the
console. The service appends each message to the journal and replies with the
saved entry. An empty text frame tells the server the client is done.

```js
const journal = new WebSocket("ws://127.0.0.1:8080/v1/entries:session");
journal.onmessage = ({ data }) => console.log(JSON.parse(data));
journal.onopen = () => {
  journal.send(JSON.stringify({ text: "from WebSocket" }));
  journal.send("");
};
```

With the `protobuf` subprotocol, the same WebSocket route uses binary Protobuf
frames. The integration tests cover both text and binary clients. SSE and
NDJSON replay end after sending the current snapshot.

## Sample responses

Successful responses use the business types defined in
[journal.proto](journal/v1/journal.proto). The service gives client-visible
errors a status with `trans.Status` and a message with `errs.Public`, and
`trans` maps them to native gRPC statuses and HTTP
[Problem Details](https://www.rfc-editor.org/rfc/rfc9457.html). `errs.Code`
stays free for the application's own business codes; `trans` does not read it.
`trans.Reason` adds the business reason to the same `errs` error; the reasons
are package-level variables, so an invalid name fails at startup. Native gRPC
carries it in `google.rpc.ErrorInfo`, and HTTP derives the `type` URI from the
same domain and reason. Diagnostic messages, private attributes, and stack
traces stay internal. The samples below assume a freshly started journal with
only the two seeded entries.

### HTTP/JSON and native gRPC

```sh
curl -si http://127.0.0.1:8080/v1/entries/1
curl -si http://127.0.0.1:8080/v1/entries/99
grpcurl -plaintext -d '{"id":"1"}' 127.0.0.1:9090 journal.v1.JournalService/Get
grpcurl -plaintext -d '{"id":"99"}' 127.0.0.1:9090 journal.v1.JournalService/Get
```

A successful query returns `200 application/json`; gRPC returns an `Entry` with
the same fields:

```json
{"id":"1","text":"journal initialized"}
```

A missing entry returns a real `404 application/problem+json` over HTTP:

```json
{
  "type": "https://journal.luminyra.dev/problems/entry-not-found",
  "title": "Not Found",
  "status": 404,
  "detail": "entry not found",
  "code": "NOT_FOUND",
  "details": [{
    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
    "reason": "ENTRY_NOT_FOUND",
    "domain": "journal.luminyra.dev"
  }]
}
```

The same failure over native gRPC:

```text
ERROR:
  Code: NotFound
  Message: entry not found
```

The status also carries a `google.rpc.ErrorInfo` with domain
`journal.luminyra.dev` and reason `ENTRY_NOT_FOUND`. Clients can tell the cause
apart by the HTTP `type` or by the RPC domain and reason.

### NDJSON and SSE

```sh
curl -fsSN 'http://127.0.0.1:8080/v1/entries:replay?after=1'
curl -fsSN -H 'Last-Event-ID: 1' http://127.0.0.1:8080/v1/entries:events
curl -siN -H 'Last-Event-ID: -1' http://127.0.0.1:8080/v1/entries:events
```

NDJSON returns `200 application/x-ndjson`; each line's `result` comes from the
streaming HTTP binding:

```json
{"result":{"id":"2","text":"ready for new entries"}}
```

SSE returns `200 text/event-stream`. An event carries an ID and the business
data, and a blank line ends it:

```text
id: 2
data: {"id":"2","text":"ready for new entries"}

```

An invalid cursor that fails before the first result or event returns
`400 application/problem+json`:

```json
{
  "type": "https://journal.luminyra.dev/problems/replay-cursor-invalid",
  "title": "Bad Request",
  "status": 400,
  "detail": "after must be a nonnegative integer",
  "code": "INVALID_ARGUMENT",
  "details": [{
    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
    "reason": "REPLAY_CURSOR_INVALID",
    "domain": "journal.luminyra.dev"
  }]
}
```

A successful NDJSON upload returns the JSON form of the Protobuf
`AppendResponse`, such as `{"count":2}`. An empty entry in the upload returns
`400` and `INVALID_ARGUMENT` before the response body starts.

### WebSocket and raw bytes

A successful WebSocket handshake has HTTP status `101`. After sending
`{"text":"from WebSocket"}`, text mode receives
`{"id":"3","text":"from WebSocket"}`; binary mode receives a Protobuf frame that
decodes to the same `Entry`. A plain HTTP request to the session route fails the
handshake with `400` and `INVALID_ARGUMENT`. On an upgraded connection, sending
`{"text":" "}` fails business validation and the client receives a
`1011 stream failed` close frame. Sending the same `AppendRequest` in binary
mode yields the same close frame.

The raw upload route accepts `application/octet-stream`. Sending `attachment`
returns `200 application/json` and `{"bytes":10}`; exceeding the 1 MiB business
quota returns `429` and `RESOURCE_EXHAUSTED`. `GET /v1/entries:export?after=1`
returns `200 text/plain; charset=utf-8` with the raw content, a tab after each ID:

```text
2	ready for new entries
```

### Errors after the response has started

Once the HTTP response headers are sent, the status is fixed. The integration
tests inject `UNAVAILABLE` after the first result and check the following:

| Protocol | What the client sees |
| --- | --- |
| NDJSON | HTTP stays 200; the last line's `error` is a Problem Details with status 503 and type `https://journal.luminyra.dev/problems/journal-offline`. |
| SSE | HTTP stays 200; the client receives the events already sent, then the stream ends. |
| Raw download | HTTP stays 200; the client receives the bytes already sent, then a truncation error. |
| Upgraded WebSocket | The handshake status stays 101; the application error ends the session with a close frame. |

## Exercise the srv lifecycle

[main.go](main.go) is the composition a real service would use: shared
resources first, then a seed hook, the gRPC endpoint, and the gateway and HTTP
server stopping together as one stage.

| Action | What you can observe |
| --- | --- |
| Normal startup | `Hook` seeds the journal, `Serve` starts gRPC and HTTP, and `/readyz` and `/livez` return 200. The `announce` hook logs both listening addresses, the HTTP one from `HTTPServer.Addr`. |
| `POST /demo/dependency/down` | `/readyz` returns 503 with only `journal` in the body. The periodic check turns gRPC health to `NOT_SERVING`. `/livez` still returns 200. |
| `POST /demo/dependency/up` | HTTP readiness recovers; gRPC health recovers with the next check. |
| SIGINT or SIGTERM | Readiness is withdrawn and the drain delay elapses. HTTP and the gateway stop in parallel inside `Together`, then gRPC and the shared `ioc` resources wind down in turn. The log line `service stopped` carries the signal as `cause`, and the exit status is 0. |

The integration tests also cover the failure paths by adding components to
the app before `Run`: a failing startup hook (rollback of gRPC, the gateway, and
the shared resources, returning `PhaseStart`), an early gRPC exit (`PhaseRun`),
a component whose `Shutdown` overruns its stage budget (`srv` calls `Close` and
records `PhaseShutdown`), and one whose `Close` also blocks (`PhaseClose`).

Check gRPC readiness:

```sh
grpcurl -plaintext -d '{}' 127.0.0.1:9090 grpc.health.v1.Health/Check
```

To observe the exit status of repeated signals precisely, build the binary and
run it directly. The first SIGINT or SIGTERM starts shutdown; a second signal
during shutdown exits immediately with status 128+signo (130 for SIGINT, 143
for SIGTERM).

```sh
GOWORK=off go build -o /tmp/srv-journal .
/tmp/srv-journal -drain-delay=2s
```

## Tests and code generation

`service_test.go` starts the real service on temporary loopback ports and covers
the protocols, HTTPS, dependency degradation, early exit, rollback, and forced
shutdown.

```sh
GOWORK=off go test -race -tags=integration ./...
```

The Protobuf source is [journal/v1/journal.proto](journal/v1/journal.proto), and
the generated files are checked in. After changing the contract, regenerate them
with a local `protoc` and a Google APIs proto directory that contains
`google/api/annotations.proto`:

```sh
GOOGLEAPIS_PROTO_DIR=/path/to/googleapis sh generate.sh
```
