# Multi-protocol order service

The in-memory `orders.v1.OrderService` shares orders across native gRPC,
HTTP, and WebSocket. Each order has an ID, a customer, a SKU, a quantity, and
a status. Alice starts with a paid order for two units of SKU-TEA. Bob's order
for one SKU-MUG has shipped. New orders start with status `PENDING`.

## Run

From the root of a `srv` checkout:

```sh
cd examples/service
go run .
```

The defaults are HTTP on `127.0.0.1:8080` and gRPC on `127.0.0.1:9090`. Change
them with `-http` and `-grpc`; `-help` lists the lifecycle flags. The
`/demo/dependency` route and gRPC reflection are meant for local exploration. Pass
`-tls-cert cert.pem -tls-key key.pem` to serve HTTPS. The example module uses
the `srv` in this repository through `replace`; the workspace also selects the local trans client and middleware. After the
planned versions are published, a standalone checkout uses the pinned modules.
The native server and gateway share recovery, request metadata propagation,
and deadline interceptors.

## Try each protocol

Keep the service running and use a second terminal for these commands. On a
fresh instance the batch creates orders 3 and 4.

```sh
# HTTP/JSON query
curl -fsS http://127.0.0.1:8080/v1/orders/1

# Native gRPC query (grpcurl uses the local reflection service)
grpcurl -plaintext -d '{"id":"1"}' 127.0.0.1:9090 orders.v1.OrderService/GetOrder

# HTTP request stream: create several orders and get one count
printf '%s\n' '{"customer":"alice","sku":"SKU-CUP","quantity":2}' \
  '{"customer":"carol","sku":"SKU-POT","quantity":1}' |
  curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  http://127.0.0.1:8080/v1/orders:batchCreate

# HTTP response stream: one NDJSON line per order
curl -fsSN 'http://127.0.0.1:8080/v1/orders?after=2'

# SSE: list orders after an event ID
curl -fsSN -H 'Last-Event-ID: 1' http://127.0.0.1:8080/v1/orders:events

# Upload a shipment label. This 67-byte PNG fits on one line.
printf '%s' 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAAAAAA6fptVAAAACklEQVR4nGNgAAAAAgABSK+kcQAAAABJRU5ErkJggg==' |
  base64 -d | curl -fsS -H 'Content-Type: image/png' --data-binary @- \
  http://127.0.0.1:8080/v1/shipments:uploadLabel

# Download a CSV of all four orders
curl -fsSN http://127.0.0.1:8080/v1/orders:export
```

Open `http://127.0.0.1:8080/livez` in a browser and try WebSocket from the
console. Each message supplies a customer, a SKU and a positive quantity.
The server replies with the complete order, including its assigned ID and
status. An empty text frame ends the request stream.

```js
const orders = new WebSocket("ws://127.0.0.1:8080/v1/orders:session");
orders.onmessage = ({ data }) => console.log(JSON.parse(data));
orders.onopen = () => {
  orders.send(JSON.stringify({ customer: "alice", sku: "SKU-CUP", quantity: 2 }));
  orders.send("");
};
```

With the `protobuf` subprotocol, the same WebSocket route uses binary Protobuf
frames. The integration tests cover both text and binary clients. SSE and
NDJSON replay end after sending the current snapshot.

## Sample responses

Successful responses use the business types defined in
[orders.proto](orders/v1/orders.proto). The service starts an endpoint with
`rpc.NewEndpoint` and attaches the browser gateway with `rest.Mount`. It gives
client-visible errors a canonical `trans.Code` with `trans.Status` and a
message with `errs.Public`. Both transports use these values for gRPC statuses
and HTTP
[Problem Details](https://www.rfc-editor.org/rfc/rfc9457.html). `errs.Code`
stays free for the application's own business codes; `trans` does not read it.
`trans.Reason` adds the business reason to the same `errs` error; the reasons
are package-level variables, so an invalid name fails at startup. Native gRPC
carries it in `google.rpc.ErrorInfo`, and HTTP derives the `type` URI from the
same domain and reason. Diagnostic messages, private attributes, and stack
traces stay internal.

Before following the samples below, stop the service with Ctrl-C in the first
terminal and run `go run .` there again. This restores the two seed
orders and clears the uploaded label. Run the remaining examples in order.

### HTTP/JSON and native gRPC

```sh
curl -si http://127.0.0.1:8080/v1/orders/1
curl -si http://127.0.0.1:8080/v1/orders/99
grpcurl -plaintext -d '{"id":"1"}' 127.0.0.1:9090 orders.v1.OrderService/GetOrder
grpcurl -plaintext -d '{"id":"99"}' 127.0.0.1:9090 orders.v1.OrderService/GetOrder
```

A successful query returns HTTP 200 and an `application/json` body. A gRPC
client receives an `Order` with the same fields.

```json
{"id":"1","sku":"SKU-TEA","customer":"alice","quantity":2,"status":"PAID"}
```

A missing order returns `404 application/problem+json` over HTTP:

```json
{
  "type": "https://orders.example.com/problems/order-not-found",
  "title": "Not Found",
  "status": 404,
  "detail": "order not found",
  "code": "NOT_FOUND",
  "details": [{
    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
    "reason": "ORDER_NOT_FOUND",
    "domain": "orders.example.com"
  }]
}
```

The same failure over native gRPC:

```text
ERROR:
  Code: NotFound
  Message: order not found
```

The status also carries a `google.rpc.ErrorInfo` with domain
`orders.example.com` and reason `ORDER_NOT_FOUND`. Clients can tell the cause
apart by the HTTP `type` or by the RPC domain and reason.

### NDJSON and SSE

```sh
curl -fsSN 'http://127.0.0.1:8080/v1/orders?after=1'
curl -fsSN -H 'Last-Event-ID: 1' http://127.0.0.1:8080/v1/orders:events
curl -siN -H 'Last-Event-ID: -1' http://127.0.0.1:8080/v1/orders:events
```

NDJSON returns `200 application/x-ndjson`; each line's `result` comes from the
streaming HTTP binding:

```json
{"result":{"id":"2","sku":"SKU-MUG","customer":"bob","quantity":1,"status":"SHIPPED"}}
```

SSE returns `200 text/event-stream`. An event carries an ID and the business
data, and a blank line ends it:

```text
id: 2
data: {"id":"2","sku":"SKU-MUG","customer":"bob","quantity":1,"status":"SHIPPED"}

```

An invalid cursor that fails before the first result or event returns
`400 application/problem+json`:

```json
{
  "type": "https://orders.example.com/problems/order-cursor-invalid",
  "title": "Bad Request",
  "status": 400,
  "detail": "after must be a nonnegative integer",
  "code": "INVALID_ARGUMENT",
  "details": [{
    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
    "reason": "ORDER_CURSOR_INVALID",
    "domain": "orders.example.com"
  }]
}
```

A successful NDJSON request stream returns a `CreateOrdersResponse`. The
two-line batch above returns `{"count":2}`. Each input needs a nonblank
customer, a nonblank SKU, and a positive quantity. An invalid first order
returns HTTP 400 with code `INVALID_ARGUMENT`.

### Raw label upload and CSV export

`UploadShipmentLabel` receives a file as a stream of `google.api.HttpBody`
messages. The service stores the bytes and media type of the most recent
upload in memory. Sending the PNG from the protocol examples returns HTTP 200
with the following JSON body.

```json
{"sizeBytes":67,"contentType":"image/png"}
```

For a PDF label, send the file with `--data-binary @label.pdf` and
`Content-Type: application/pdf`. An upload larger than 1 MiB returns HTTP 429
with code `RESOURCE_EXHAUSTED`.

Export orders after ID 1 from the restarted service.

```sh
curl -fsSN 'http://127.0.0.1:8080/v1/orders:export?after=1'
```

The response has status 200 and content type `text/csv; charset=utf-8`.
The header and each order row end in CRLF.

```csv
id,customer,sku,quantity,status
2,bob,SKU-MUG,1,SHIPPED
```

### WebSocket

A successful WebSocket handshake has HTTP status 101. Reload the browser page
and run the WebSocket example against the restarted service. In text mode, the response to Alice's request
for two units of SKU-CUP contains the newly assigned ID and initial status.

```json
{"id":"3","sku":"SKU-CUP","customer":"alice","quantity":2,"status":"PENDING"}
```

Binary mode receives a Protobuf frame that decodes to the same `Order`. A
plain HTTP request to the session route fails the handshake with HTTP 400 and
`INVALID_ARGUMENT`. On an upgraded connection, a request such as
`{"customer":"alice","sku":"SKU-CUP","quantity":0}` fails validation and
closes the session with `1011 stream failed`. The binary representation of the
same request yields the same close frame.

### Errors after the response has started

Once the HTTP response headers are sent, the status is fixed. The integration
tests inject `UNAVAILABLE` after the first result and check the following:

| Protocol | What the client sees |
| --- | --- |
| NDJSON | HTTP stays 200; the last line's `error` is a Problem Details with status 503 and type `https://orders.example.com/problems/order-store-offline`. |
| SSE | HTTP stays 200; the client receives the events already sent, then the stream ends. |
| Raw download | HTTP stays 200; the client receives the bytes already sent, then a truncation error. |
| Upgraded WebSocket | The handshake status stays 101; the application error ends the session with a close frame. |

## Exercise the srv lifecycle

[main.go](main.go) is the composition a real service would use: shared
resources first, then a seed hook, the gRPC endpoint, and the gateway and HTTP
server stopping together as one stage. A worker counts pending orders every
five seconds and logs the count at Debug level. Its shutdown stage cancels
the worker before the shared store closes.

| Action | What you can observe |
| --- | --- |
| Normal startup | `Hook` creates the two sample orders, `Serve` starts gRPC and HTTP, and `/startz`, `/readyz` and `/livez` return 200. The `announce` hook logs both listening addresses, the HTTP one from `HTTPServer.Addr`. |
| `POST /demo/dependency/down` | `/readyz` returns 503 with only `orders` in the body. The periodic check turns gRPC health to `NOT_SERVING`. `/livez` still returns 200. |
| `POST /demo/dependency/up` | HTTP readiness recovers; gRPC health recovers with the next check. |
| SIGINT or SIGTERM | Readiness is withdrawn and the drain delay elapses. HTTP and the gateway stop in parallel inside `Together`, then gRPC and the shared `ioc` resources wind down in turn. The log line `service stopped` carries the signal as `cause`, and the exit status is 0. |

The integration tests also cover the failure paths by adding components to
the app before `Run`: a failing startup hook (rollback of gRPC, the gateway, and
the shared resources, returning `PhaseStart`), an early gRPC exit (`PhaseRun`),
a component whose `Shutdown` overruns its stage budget (`srv` calls `Close` and
records `PhaseShutdown`), and one whose `Close` also blocks (`PhaseClose`).

Check startup and gRPC readiness. The startup probe continues to report 200
when the store is down.

```sh
curl -fsS http://127.0.0.1:8080/startz
```


```sh
grpcurl -plaintext -d '{}' 127.0.0.1:9090 grpc.health.v1.Health/Check
```

To observe the exit status of repeated signals, stop the running instance.
Build and run the binary directly from the example module. The first SIGINT
or SIGTERM starts shutdown. A second signal during shutdown exits immediately
with status 128+signo (130 for SIGINT, 143 for SIGTERM).

```sh
go build -o /tmp/srv-orders .
/tmp/srv-orders -drain-delay=2s
```

## Tests and code generation

`service_test.go` starts the real service on temporary loopback ports and covers
the protocols, HTTPS, dependency degradation, early exit, rollback, and forced
shutdown.

```sh
go test -race -tags=integration ./...
```

The Protobuf source is [orders/v1/orders.proto](orders/v1/orders.proto), and
the generated files are checked in. After changing the contract, regenerate them
with a local `protoc` and a Google APIs proto directory that contains
`google/api/annotations.proto`:

```sh
GOOGLEAPIS_PROTO_DIR=/path/to/googleapis sh generate.sh
```
