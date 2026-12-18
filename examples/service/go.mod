module github.com/luminyra/srv/examples/service

go 1.27

require (
	github.com/luminyra/errs v0.2.0
	github.com/luminyra/ioc v0.2.0
	github.com/luminyra/sl v0.7.0
	github.com/luminyra/srv v0.7.0
	github.com/luminyra/trans v0.6.0
	github.com/luminyra/trans/proto v0.3.3
	github.com/luminyra/trans/rest v0.5.0
	github.com/luminyra/trans/rpc v0.6.0
	github.com/luminyra/trans/sse v0.3.0
	github.com/luminyra/trans/ws v0.5.0
	google.golang.org/genproto/googleapis/api v0.0.0-20261214173527-5f09e1c32006
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261208174415-ec42e8b014cb
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/luminyra/coll v0.1.2 // indirect
	github.com/luminyra/conc v0.5.0 // indirect
	github.com/luminyra/disc v0.5.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/luminyra/resil v0.6.1 // indirect
	github.com/luminyra/veto v0.3.1 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)

replace github.com/luminyra/srv => ../..
