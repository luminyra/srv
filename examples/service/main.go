// Command service composes an order service with srv: one Protobuf service
// exposed over native gRPC and browser transports, plus shared resources and a
// dependency check.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/luminyra/ioc"
	"github.com/luminyra/sl"
	"github.com/luminyra/srv"
	ordersv1 "github.com/luminyra/srv/examples/service/orders/v1"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"github.com/luminyra/trans/sse"
	"github.com/luminyra/trans/ws"
	"google.golang.org/grpc/reflection"
)

type config struct {
	httpAddr  string
	grpcAddr  string
	tls       *tls.Config
	lifecycle srv.Config
}

// service is the assembled process: the app and the components it owns.
type service struct {
	app      *srv.App
	store    *orderStore
	endpoint *rpc.Endpoint
	web      *srv.HTTPServer
}

func main() {
	ctx, stop := srv.SignalContext(context.Background())
	code := command(ctx, os.Args[1:], os.Stderr)
	stop()
	os.Exit(code)
}

func command(ctx context.Context, args []string, output io.Writer) int {
	flags := flag.NewFlagSet("service", flag.ContinueOnError)
	flags.SetOutput(output)
	cfg := config{}
	flags.StringVar(&cfg.httpAddr, "http", "127.0.0.1:8080", "HTTP listen address")
	flags.StringVar(&cfg.grpcAddr, "grpc", "127.0.0.1:9090", "gRPC listen address")
	cert := flags.String("tls-cert", "", "optional HTTP TLS certificate in PEM format")
	key := flags.String("tls-key", "", "optional HTTP TLS private key in PEM format")
	flags.DurationVar(&cfg.lifecycle.StartTimeout, "start-timeout", 5*time.Second, "time allowed for one startup step")
	flags.DurationVar(&cfg.lifecycle.DrainDelay, "drain-delay", 300*time.Millisecond, "delay after withdrawing readiness")
	flags.DurationVar(&cfg.lifecycle.ShutdownTimeout, "shutdown-timeout", 4*time.Second, "total shutdown budget")
	flags.DurationVar(&cfg.lifecycle.StageReserve, "stage-reserve", 300*time.Millisecond, "target time reserved per shutdown stage")
	flags.DurationVar(&cfg.lifecycle.CheckTimeout, "check-timeout", 250*time.Millisecond, "time allowed for one dependency check")
	flags.DurationVar(&cfg.lifecycle.CheckInterval, "check-interval", 500*time.Millisecond, "interval for updating gRPC health")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	logger := slog.New(sl.NewFormatHandler(
		slog.NewJSONHandler(output, &slog.HandlerOptions{Level: slog.LevelDebug}),
		sl.Redact("password", "token", "authorization"),
		sl.FormatErrors(),
	))
	if err := run(ctx, cfg, *cert, *key, logger); err != nil {
		var attrs []any
		if failure, ok := errors.AsType[*srv.Error](err); ok {
			attrs = append(attrs, "component", failure.Component, "phase", failure.Phase)
		}
		logger.Error("service failed", append(attrs, "err", err)...)
		return 1
	}
	return 0
}

func run(ctx context.Context, cfg config, certFile, keyFile string, logger *slog.Logger) error {
	if certFile != "" || keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return err
		}
		cfg.tls = &tls.Config{Certificates: []tls.Certificate{cert}}
	}
	svc, err := newService(cfg, logger)
	if err != nil {
		return err
	}
	err = svc.app.Run(ctx)
	if ctx.Err() != nil {
		// The cause names the signal that started shutdown.
		logger.Info("service stopped", "cause", context.Cause(ctx))
	}
	return err
}

func newService(cfg config, logger *slog.Logger) (*service, error) {
	container := ioc.New()
	container.Provide(func(*ioc.Container) (*orderStore, error) {
		return &orderStore{logger: logger}, nil
	})
	store, err := container.Resolve[*orderStore]()
	if err != nil {
		return nil, err
	}

	unary, streams := mw.ServerChain(mw.Propagate(), mw.Deadline(mw.DeadlineConfig{}))
	endpoint := rpc.NewEndpoint(cfg.grpcAddr, rpc.Options{
		Logger:             logger,
		UnaryInterceptors:  unary,
		StreamInterceptors: streams,
	})
	gateway := rest.Mount(endpoint, rest.Options{
		ForwardHeaders: []string{"X-Request-ID", "X-Tenant"},
		SSE:            &sse.Server{Logger: logger},
		WebSocket:      &ws.Server{Logger: logger},
	})
	if err := ordersv1.RegisterOrderServiceTrans(gateway, &orderRPC{store: store}); err != nil {
		return nil, errors.Join(err, endpoint.Close(), container.Close(context.Background()))
	}
	// Reflection lets grpcurl explore this loopback service.
	reflection.Register(endpoint.Server())

	cfg.lifecycle.Logger = logger
	app, err := srv.New(cfg.lifecycle)
	if err != nil {
		return nil, errors.Join(err, endpoint.Close(), container.Close(context.Background()))
	}
	mux := http.NewServeMux()
	mux.Handle("GET /startz", app.StartedHandler())
	mux.Handle("GET /readyz", app.ReadyHandler())
	mux.Handle("GET /livez", srv.LiveHandler())
	// Toggle the order store to watch readiness and gRPC health change.
	mux.HandleFunc("POST /demo/dependency/{state}", func(w http.ResponseWriter, r *http.Request) {
		switch state := r.PathValue("state"); state {
		case "up", "down":
			store.setDown(state == "down")
			w.WriteHeader(http.StatusNoContent)
		default:
			gateway.WriteError(w, r, orderError(trans.InvalidArgument, reasonDependencyStateInvalid,
				"use up or down", "invalid demo dependency state", slog.String("state", state)))
		}
	})
	mux.Handle("/", gateway)
	web := srv.HTTP(cfg.httpAddr, &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		TLSConfig:         cfg.tls,
	})

	app.Add(
		// Shared resources are registered first, so they are released last.
		srv.Cleanup("ioc", container.Close),
		srv.Hook("seed", func(context.Context) error {
			if _, err := store.create(&ordersv1.CreateOrderRequest{Customer: "alice", Sku: "SKU-TEA", Quantity: 2}, "PAID"); err != nil {
				return err
			}
			_, err := store.create(&ordersv1.CreateOrderRequest{Customer: "bob", Sku: "SKU-MUG", Quantity: 1}, "SHIPPED")
			return err
		}, nil),
		srv.Serve("grpc", endpoint),
		// The gateway drains its streams while HTTP stops accepting requests.
		srv.Together(
			srv.Drain("gateway", gateway),
			srv.Serve("http", web),
		),
		srv.Worker("pending-orders", store.logPending),
		srv.Hook("announce", func(context.Context) error {
			logger.Info("listening", "http", web.Addr().String(), "grpc", endpoint.Addr().String())
			return nil
		}, nil),
	)
	app.Check("orders", store.Check)
	return &service{app: app, store: store, endpoint: endpoint, web: web}, nil
}
