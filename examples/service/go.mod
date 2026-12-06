module github.com/luminyra/srv/examples/service

go 1.27

require (
	github.com/gorilla/websocket v1.5.3
	github.com/luminyra/errs v0.1.0
	github.com/luminyra/ioc v0.1.1
	github.com/luminyra/sl v0.1.0
	github.com/luminyra/srv v0.0.0
	github.com/luminyra/trans v0.1.0
	github.com/luminyra/trans/proto v0.1.0
	github.com/luminyra/trans/sse v0.1.0
	github.com/luminyra/trans/ws v0.1.0
	google.golang.org/genproto/googleapis/api v0.0.0-20261012220534-4341edf3f941
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261005182115-fad411399dd8
	google.golang.org/grpc v1.84.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/luminyra/conc v0.1.0 // indirect
	golang.org/x/net v0.61.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
)

replace github.com/luminyra/srv => ../..
